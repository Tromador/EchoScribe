//! Bounded live FLAC stage downstream of authoritative capture.
//!
//! The capture consumer only performs `try_send`; encoding and filesystem work
//! happen here. Tracks are keyed by Discord user, remain `.flac.part`, and are
//! never restarted after continuity or encoder failure.

use std::{
    collections::{HashMap, HashSet},
    fs::{File, OpenOptions},
    io::{self, BufWriter},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use flac_codec::encode::{FlacSampleWriter, Options};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

use crate::{
    alignment::frame_span,
    diagnostics::{CHANNELS, SAMPLE_RATE, SAMPLES_PER_TICK},
    identity::ResolvedFrame,
};

pub(crate) const QUEUE_CAPACITY: usize = 1024;
const BITS_PER_SAMPLE: u32 = 16;
const SILENCE_BLOCK_SAMPLES: usize = 4096;
const SILENCE_BLOCK: [i32; SILENCE_BLOCK_SAMPLES] = [0; SILENCE_BLOCK_SAMPLES];

#[derive(Clone, Debug, Eq, PartialEq)]
/// Capture-side terminal decision after a frame cannot enter the FLAC queue.
pub(crate) struct TrackAbandonment {
    pub(crate) discord_user_id: u64,
    pub(crate) tick: u64,
    pub(crate) elapsed_nanos: u64,
    pub(crate) reason: &'static str,
    pub(crate) queue_depth: usize,
    pub(crate) queue_capacity: usize,
    pub(crate) queue_high_water: usize,
}

#[derive(Default)]
/// Atomics shared between queue production and shutdown reporting.
pub(crate) struct QueueMetrics {
    accepted: AtomicU64,
    enqueue_failures: AtomicU64,
    high_water: AtomicUsize,
    warning_crossings: AtomicU64,
}

/// Producer/control handle for the separately scheduled encoder loop.
pub(crate) struct LiveFlacStage {
    sender: mpsc::Sender<ResolvedFrame>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<StageSummary>,
    failure_receiver: mpsc::UnboundedReceiver<TrackFailure>,
    metrics: Arc<QueueMetrics>,
    abandoned_users: HashSet<u64>,
    warning_armed: bool,
}

#[derive(Default)]
/// Results owned by the encoder worker after draining accepted input.
pub(crate) struct StageSummary {
    pub(crate) tracks: Vec<LiveTrackSummary>,
    pub(crate) failures: Vec<TrackFailure>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// Accounting for one live Discord-user track.
pub(crate) struct LiveTrackSummary {
    pub(crate) discord_user_id: u64,
    pub(crate) display_name: String,
    pub(crate) path: PathBuf,
    pub(crate) first_tick: u64,
    pub(crate) frames: u64,
    pub(crate) source_samples: u64,
    pub(crate) inserted_silence_samples: u64,
    pub(crate) nonstandard_frames: u64,
    pub(crate) source_ssrcs: Vec<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// Terminal writer failure returned to capture for durable recording.
pub(crate) struct TrackFailure {
    pub(crate) discord_user_id: u64,
    pub(crate) tick: u64,
    pub(crate) elapsed_nanos: u64,
    pub(crate) reason: &'static str,
    pub(crate) message: String,
    pub(crate) partial_track: Option<LiveTrackSummary>,
}

impl LiveFlacStage {
    /// Start the worker after capture has prepared the session's track directory.
    pub(crate) fn start(session_directory: &Path) -> Self {
        Self::start_with_capacity(session_directory, QUEUE_CAPACITY)
    }

    fn start_with_capacity(session_directory: &Path, capacity: usize) -> Self {
        let directory = session_directory.join("tracks");
        let (sender, receiver) = mpsc::channel(capacity);
        let (stop, stop_receiver) = oneshot::channel();
        let (failure_sender, failure_receiver) = mpsc::unbounded_channel();
        let metrics = Arc::new(QueueMetrics::default());
        let task = tokio::spawn(run(receiver, stop_receiver, failure_sender, directory));

        Self {
            sender,
            stop,
            task,
            failure_receiver,
            metrics,
            abandoned_users: HashSet::new(),
            warning_armed: true,
        }
    }

    pub(crate) fn try_send(&mut self, frame: ResolvedFrame) -> Option<TrackAbandonment> {
        // This method is on the authoritative consumer's hot path: never await
        // queue capacity or perform encoder/file work here.
        if self.abandoned_users.contains(&frame.discord_user_id) {
            return None;
        }

        let depth_before = self.depth();
        self.observe_depth(depth_before);

        let user_id = frame.discord_user_id;
        let tick = frame.tick;
        let elapsed_nanos = frame.elapsed_nanos;
        match self.sender.try_send(frame) {
            Ok(()) => {
                self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
                let depth = depth_before + 1;
                self.metrics.high_water.fetch_max(depth, Ordering::Relaxed);
                self.observe_depth(depth);
                None
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics
                    .enqueue_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .high_water
                    .fetch_max(self.sender.max_capacity(), Ordering::Relaxed);
                self.abandon(
                    user_id,
                    tick,
                    elapsed_nanos,
                    "queue_full",
                    self.sender.max_capacity(),
                )
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics
                    .enqueue_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.abandon(user_id, tick, elapsed_nanos, "queue_closed", depth_before)
            }
        }
    }

    pub(crate) fn abandon_user(
        &mut self,
        discord_user_id: u64,
        tick: u64,
        elapsed_nanos: u64,
        reason: &'static str,
    ) -> Option<TrackAbandonment> {
        // Identity loss and queue loss use the same terminal user-level gate.
        self.abandon(discord_user_id, tick, elapsed_nanos, reason, self.depth())
    }

    pub(crate) fn take_encoder_failures(&mut self) -> Vec<TrackFailure> {
        // Capture drains feedback before applying each new routing-action batch.
        let mut failures = Vec::new();
        while let Ok(failure) = self.failure_receiver.try_recv() {
            if failure.discord_user_id != 0 {
                self.abandoned_users.insert(failure.discord_user_id);
            }
            failures.push(failure);
        }
        failures
    }

    fn abandon(
        &mut self,
        discord_user_id: u64,
        tick: u64,
        elapsed_nanos: u64,
        reason: &'static str,
        queue_depth: usize,
    ) -> Option<TrackAbandonment> {
        self.abandoned_users
            .insert(discord_user_id)
            .then(|| TrackAbandonment {
                discord_user_id,
                tick,
                elapsed_nanos,
                reason,
                queue_depth,
                queue_capacity: self.sender.max_capacity(),
                queue_high_water: self.metrics.high_water.load(Ordering::Relaxed),
            })
    }

    pub(crate) fn depth(&self) -> usize {
        self.sender.max_capacity() - self.sender.capacity()
    }

    fn observe_depth(&mut self, depth: usize) {
        let capacity = self.sender.max_capacity();
        let warning_depth = capacity * 3 / 4;
        let warning_rearm_depth = capacity / 2;
        // Hysteresis avoids one warning per frame while depth oscillates around
        // the 75% threshold.
        if depth < warning_rearm_depth {
            self.warning_armed = true;
        } else if self.warning_armed && depth >= warning_depth {
            self.warning_armed = false;
            self.metrics
                .warning_crossings
                .fetch_add(1, Ordering::Relaxed);
            eprintln!(
                "Live FLAC queue reached {depth}/{capacity} frames; \
                 warning re-arms below {warning_rearm_depth}."
            );
        }
    }

    pub(crate) async fn stop(self) -> StageReport {
        let Self {
            sender,
            stop,
            task,
            metrics,
            abandoned_users,
            failure_receiver: _,
            ..
        } = self;
        drop(sender);
        let _ = stop.send(());
        let summary = match task.await {
            Ok(summary) => summary,
            Err(error) => StageSummary {
                // User zero denotes failure of the shared worker rather than a
                // particular Discord participant.
                failures: vec![TrackFailure {
                    discord_user_id: 0,
                    tick: 0,
                    elapsed_nanos: 0,
                    reason: "worker_failed",
                    message: error.to_string(),
                    partial_track: None,
                }],
                ..StageSummary::default()
            },
        };

        StageReport {
            accepted: metrics.accepted.load(Ordering::Relaxed),
            enqueue_failures: metrics.enqueue_failures.load(Ordering::Relaxed),
            high_water: metrics.high_water.load(Ordering::Relaxed),
            warning_crossings: metrics.warning_crossings.load(Ordering::Relaxed),
            abandoned_users,
            summary,
        }
    }
}

/// Queue telemetry and writer outcomes returned at deterministic shutdown.
pub(crate) struct StageReport {
    pub(crate) accepted: u64,
    pub(crate) enqueue_failures: u64,
    pub(crate) high_water: usize,
    pub(crate) warning_crossings: u64,
    pub(crate) abandoned_users: HashSet<u64>,
    pub(crate) summary: StageSummary,
}

async fn run(
    mut receiver: mpsc::Receiver<ResolvedFrame>,
    mut stop: oneshot::Receiver<()>,
    failure_sender: mpsc::UnboundedSender<TrackFailure>,
    directory: PathBuf,
) -> StageSummary {
    // One managed loop provides deterministic writer ownership and shutdown.
    // Individual writer failures are isolated through the abandoned-user set.
    let mut writers = HashMap::<u64, Track>::new();
    let mut abandoned = HashSet::new();
    let mut failures = Vec::new();

    loop {
        tokio::select! {
            biased;
            _ = &mut stop => {
                // Closing first fixes the accepted work set, which is drained
                // completely before encoder finalisation.
                receiver.close();
                while let Some(frame) = receiver.recv().await {
                    write_frame(
                        &directory,
                        &mut writers,
                        &mut abandoned,
                        &mut failures,
                        &failure_sender,
                        frame,
                    );
                }
                break;
            }
            frame = receiver.recv() => {
                match frame {
                    Some(frame) => write_frame(
                        &directory,
                        &mut writers,
                        &mut abandoned,
                        &mut failures,
                        &failure_sender,
                        frame,
                    ),
                    None => break,
                }
            }
        }
    }

    let mut tracks = Vec::new();
    for (user_id, track) in writers {
        match track.finalize(user_id) {
            Ok(summary) => tracks.push(summary),
            Err(failure) => failures.push(failure),
        }
    }
    tracks.sort_unstable_by_key(|track| track.discord_user_id);
    failures.sort_unstable_by_key(|failure| failure.discord_user_id);
    StageSummary { tracks, failures }
}

fn write_frame(
    directory: &Path,
    writers: &mut HashMap<u64, Track>,
    abandoned: &mut HashSet<u64>,
    failures: &mut Vec<TrackFailure>,
    failure_sender: &mpsc::UnboundedSender<TrackFailure>,
    frame: ResolvedFrame,
) {
    if abandoned.contains(&frame.discord_user_id) {
        return;
    }

    let result = match writers.entry(frame.discord_user_id) {
        std::collections::hash_map::Entry::Occupied(mut entry) => {
            entry.get_mut().write_frame(&frame)
        }
        std::collections::hash_map::Entry::Vacant(entry) => {
            match Track::create(
                directory,
                frame.discord_user_id,
                frame.tick,
                frame.display_name.clone(),
            ) {
                Ok(mut track) => {
                    let result = track.write_frame(&frame);
                    entry.insert(track);
                    result
                }
                Err(error) => Err(error),
            }
        }
    };

    if let Err(error) = result {
        // Removing the writer and remembering the user makes failure terminal;
        // queued or future frames cannot create a replacement.
        abandoned.insert(frame.discord_user_id);
        let partial_track = writers
            .remove(&frame.discord_user_id)
            .map(|track| track.summary(frame.discord_user_id));
        let failure = TrackFailure {
            discord_user_id: frame.discord_user_id,
            tick: frame.tick,
            elapsed_nanos: frame.elapsed_nanos,
            reason: "encoder_error",
            message: error.to_string(),
            partial_track,
        };
        let _ = failure_sender.send(failure.clone());
        failures.push(failure);
    }
}

struct Track {
    writer: FlacSampleWriter<BufWriter<File>>,
    display_name: String,
    path: PathBuf,
    first_tick: u64,
    next_tick: u64,
    frames: u64,
    source_samples: u64,
    inserted_silence_samples: u64,
    nonstandard_frames: u64,
    last_elapsed_nanos: u64,
    source_ssrcs: HashSet<u32>,
    sample_buffer: Vec<i32>,
}

impl Track {
    fn create(
        directory: &Path,
        discord_user_id: u64,
        first_tick: u64,
        display_name: String,
    ) -> io::Result<Self> {
        let path = directory.join(format!("user-{discord_user_id}.flac.part"));
        let writer = FlacSampleWriter::create(
            &path,
            Options::default(),
            SAMPLE_RATE,
            BITS_PER_SAMPLE,
            CHANNELS as u8,
            None,
        )
        .map_err(flac_error)?;

        Ok(Self {
            writer,
            display_name,
            path,
            first_tick,
            next_tick: 0,
            frames: 0,
            source_samples: 0,
            inserted_silence_samples: 0,
            nonstandard_frames: 0,
            last_elapsed_nanos: 0,
            source_ssrcs: HashSet::new(),
            sample_buffer: Vec::with_capacity(SAMPLES_PER_TICK as usize),
        })
    }

    fn write_frame(&mut self, frame: &ResolvedFrame) -> io::Result<()> {
        // Every user track begins at session sample zero.
        let written = self
            .source_samples
            .checked_add(self.inserted_silence_samples)
            .ok_or_else(|| io::Error::other("live FLAC length overflow"))?;
        let span = frame_span(
            true,
            frame.tick,
            self.next_tick,
            written,
            frame.samples.len() as u64,
        )?;
        let silence_samples = span.silence;
        self.write_silence(silence_samples)?;
        self.sample_buffer.clear();
        self.sample_buffer
            .extend(frame.samples.iter().map(|sample| i32::from(*sample)));
        self.writer.write(&self.sample_buffer).map_err(flac_error)?;

        self.display_name.clone_from(&frame.display_name);
        self.next_tick = frame
            .tick
            .checked_add(1)
            .ok_or_else(|| io::Error::other("live FLAC tick counter overflow"))?;
        self.frames += 1;
        self.source_samples += frame.samples.len() as u64;
        self.inserted_silence_samples += silence_samples;
        self.source_ssrcs.insert(frame.source_ssrc);
        self.last_elapsed_nanos = frame.elapsed_nanos;
        if frame.samples.len() as u64 != SAMPLES_PER_TICK {
            self.nonstandard_frames += 1;
        }
        Ok(())
    }

    fn write_silence(&mut self, mut samples: u64) -> io::Result<()> {
        while samples > 0 {
            let length = usize::try_from(samples.min(SILENCE_BLOCK_SAMPLES as u64))
                .expect("silence block length always fits usize");
            self.writer
                .write(&SILENCE_BLOCK[..length])
                .map_err(flac_error)?;
            samples -= length as u64;
        }
        Ok(())
    }

    fn finalize(self, discord_user_id: u64) -> Result<LiveTrackSummary, TrackFailure> {
        let tick = self.next_tick.saturating_sub(1);
        let path = self.path.clone();
        let summary = self.summary(discord_user_id);
        if let Err(error) = self
            .writer
            .finalize()
            .map_err(flac_error)
            .and_then(|()| OpenOptions::new().write(true).open(&path)?.sync_all())
        {
            return Err(TrackFailure {
                discord_user_id,
                tick,
                elapsed_nanos: self.last_elapsed_nanos,
                reason: "encoder_error",
                message: error.to_string(),
                partial_track: Some(summary),
            });
        }

        Ok(summary)
    }

    fn summary(&self, discord_user_id: u64) -> LiveTrackSummary {
        let mut source_ssrcs = self.source_ssrcs.iter().copied().collect::<Vec<_>>();
        source_ssrcs.sort_unstable();
        LiveTrackSummary {
            discord_user_id,
            display_name: self.display_name.clone(),
            path: self.path.clone(),
            first_tick: self.first_tick,
            frames: self.frames,
            source_samples: self.source_samples,
            inserted_silence_samples: self.inserted_silence_samples,
            nonstandard_frames: self.nonstandard_frames,
            source_ssrcs,
        }
    }
}

fn flac_error(error: flac_codec::Error) -> io::Error {
    io::Error::other(error)
}

#[cfg(test)]
mod tests {
    use std::{
        env, fs, process,
        time::{SystemTime, UNIX_EPOCH},
    };

    use flac_codec::decode::FlacSampleReader;

    use super::*;

    #[tokio::test]
    async fn one_user_track_merges_ssrcs_and_preserves_alignment() {
        let session = test_directory("aligned");
        fs::create_dir(session.join("tracks")).unwrap();
        let mut stage = LiveFlacStage::start(&session);

        assert!(stage.try_send(frame(11, 100, 2, 960, 100)).is_none());
        assert!(stage.try_send(frame(11, 200, 4, 480, 200)).is_none());
        let report = stage.stop().await;

        assert!(report.summary.failures.is_empty());
        assert_eq!(report.summary.tracks.len(), 1);
        let track = &report.summary.tracks[0];
        assert_eq!(track.discord_user_id, 11);
        assert_eq!(track.first_tick, 2);
        assert_eq!(track.frames, 2);
        assert_eq!(track.source_samples, 1440);
        assert_eq!(track.inserted_silence_samples, 3 * SAMPLES_PER_TICK);
        assert_eq!(track.nonstandard_frames, 1);
        assert_eq!(track.source_ssrcs, [100, 200]);
        assert!(track.path.ends_with("tracks/user-11.flac.part"));
        assert!(!session.join("tracks/user-11.flac").exists());

        let mut reader = FlacSampleReader::open(&track.path).unwrap();
        let mut samples = Vec::new();
        reader.read_to_end(&mut samples).unwrap();
        assert_eq!(samples.len(), 5 * SAMPLES_PER_TICK as usize - 480);
        assert!(samples[..1920].iter().all(|sample| *sample == 0));
        assert!(samples[1920..2880].iter().all(|sample| *sample == 100));
        assert!(samples[2880..3840].iter().all(|sample| *sample == 0));
        assert!(samples[3840..].iter().all(|sample| *sample == 200));

        fs::remove_dir_all(session).unwrap();
    }

    #[tokio::test]
    async fn variable_frame_lengths_do_not_displace_later_speech() {
        let session = test_directory("variable-alignment");
        fs::create_dir(session.join("tracks")).unwrap();
        let mut stage = LiveFlacStage::start(&session);
        for frame in [
            frame(11, 100, 0, 480, 10),
            frame(11, 100, 1, 1920, 20),
            frame(11, 100, 4, 960, 30),
            frame(22, 200, 4, 960, 40),
        ] {
            assert!(stage.try_send(frame).is_none());
        }
        let report = stage.stop().await;
        assert!(report.summary.failures.is_empty());
        for track in report.summary.tracks {
            let mut reader = FlacSampleReader::open(&track.path).unwrap();
            let mut pcm = Vec::new();
            reader.read_to_end(&mut pcm).unwrap();
            assert_eq!(pcm.len(), 4800);
            if track.discord_user_id == 11 {
                assert!(pcm[..480].iter().all(|s| *s == 10));
                assert!(pcm[480..960].iter().all(|s| *s == 0));
                assert!(pcm[960..2880].iter().all(|s| *s == 20));
                assert!(pcm[2880..3840].iter().all(|s| *s == 0));
                assert!(pcm[3840..].iter().all(|s| *s == 30));
            } else {
                assert!(pcm[..3840].iter().all(|s| *s == 0));
                assert!(pcm[3840..].iter().all(|s| *s == 40));
            }
        }
        fs::remove_dir_all(session).unwrap();
    }

    #[tokio::test]
    async fn queue_full_abandons_only_rejected_user_without_blocking() {
        let session = test_directory("queue-full");
        fs::create_dir(session.join("tracks")).unwrap();
        let directory = session.join("tracks");
        let (sender, receiver) = mpsc::channel(1);
        let (stop, stop_receiver) = oneshot::channel();
        let metrics = Arc::new(QueueMetrics::default());
        let task = tokio::spawn(async move {
            let _receiver = receiver;
            let _ = stop_receiver.await;
            StageSummary::default()
        });
        let (_failure_sender, failure_receiver) = mpsc::unbounded_channel();
        let mut stage = LiveFlacStage {
            sender,
            stop,
            task,
            failure_receiver,
            metrics: Arc::clone(&metrics),
            abandoned_users: HashSet::new(),
            warning_armed: true,
        };

        assert!(stage.try_send(frame(11, 100, 10, 960, 1)).is_none());
        let abandonment = stage
            .try_send(frame(22, 200, 10, 960, 2))
            .expect("second frame should find the queue full");
        assert_eq!(abandonment.discord_user_id, 22);
        assert_eq!(abandonment.reason, "queue_full");
        assert_eq!(abandonment.queue_depth, 1);
        assert_eq!(abandonment.queue_capacity, 1);
        assert_eq!(abandonment.queue_high_water, 1);

        assert!(stage.try_send(frame(22, 200, 11, 960, 3)).is_none());
        assert_eq!(metrics.accepted.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.enqueue_failures.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.high_water.load(Ordering::Relaxed), 1);
        assert!(!stage.abandoned_users.contains(&11));
        assert!(stage.abandoned_users.contains(&22));

        let report = stage.stop().await;
        assert_eq!(report.abandoned_users, HashSet::from([22]));
        fs::remove_dir_all(directory.parent().unwrap()).unwrap();
    }

    #[tokio::test]
    async fn encoder_error_abandons_track_without_replacement() {
        let session = test_directory("encoder-error");
        let tracks = session.join("tracks");
        fs::create_dir_all(tracks.join("user-11.flac.part")).unwrap();
        let mut stage = LiveFlacStage::start(&session);

        assert!(stage.try_send(frame(11, 100, 10, 960, 1)).is_none());
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let failures = stage.take_encoder_failures();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].discord_user_id, 11);
        assert_eq!(failures[0].reason, "encoder_error");

        assert!(stage.try_send(frame(11, 200, 11, 960, 2)).is_none());
        let report = stage.stop().await;
        assert_eq!(report.accepted, 1);
        assert_eq!(report.summary.failures.len(), 1);
        assert!(tracks.join("user-11.flac.part").is_dir());
        assert!(!tracks.join("user-11.flac").exists());

        fs::remove_dir_all(session).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn final_file_sync_error_keeps_the_part_name() {
        use std::os::unix::fs::PermissionsExt;

        let session = test_directory("final-sync-error");
        fs::create_dir(session.join("tracks")).unwrap();
        let part_path = session.join("tracks/user-11.flac.part");
        let mut stage = LiveFlacStage::start(&session);
        assert!(stage.try_send(frame(11, 100, 0, 960, 1)).is_none());

        for _ in 0..100 {
            if part_path.exists() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(part_path.is_file());
        fs::set_permissions(&part_path, fs::Permissions::from_mode(0o400)).unwrap();

        let report = stage.stop().await;

        assert_eq!(report.summary.failures.len(), 1);
        assert_eq!(report.summary.failures[0].reason, "encoder_error");
        assert!(report.summary.failures[0].partial_track.is_some());
        assert!(part_path.is_file());
        assert!(!session.join("tracks/user-11.flac").exists());

        fs::set_permissions(&part_path, fs::Permissions::from_mode(0o600)).unwrap();
        fs::remove_dir_all(session).unwrap();
    }

    #[tokio::test]
    async fn backlog_warning_rearms_only_below_half_capacity() {
        let session = test_directory("warning");
        fs::create_dir(session.join("tracks")).unwrap();
        let mut stage = LiveFlacStage::start_with_capacity(&session, 4);

        stage.observe_depth(3);
        stage.observe_depth(4);
        assert_eq!(stage.metrics.warning_crossings.load(Ordering::Relaxed), 1);
        stage.observe_depth(2);
        stage.observe_depth(3);
        assert_eq!(stage.metrics.warning_crossings.load(Ordering::Relaxed), 1);
        stage.observe_depth(1);
        stage.observe_depth(3);
        assert_eq!(stage.metrics.warning_crossings.load(Ordering::Relaxed), 2);

        stage.stop().await;
        fs::remove_dir_all(session).unwrap();
    }

    fn frame(
        discord_user_id: u64,
        source_ssrc: u32,
        tick: u64,
        samples: usize,
        value: i16,
    ) -> ResolvedFrame {
        ResolvedFrame {
            discord_user_id,
            display_name: discord_user_id.to_string(),
            source_ssrc,
            elapsed_nanos: tick * 20_000_000,
            tick,
            samples: vec![value; samples],
        }
    }

    fn test_directory(label: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "echoscribe-live-flac-{label}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&directory).unwrap();
        directory
    }
}
