//! Authoritative capture boundary and consumer.
//!
//! Songbird callbacks enqueue bounded records without waiting. One consumer
//! owns journal ordering, durability checkpoints and the optional diagnostic
//! WAV. Routine per-user FLAC is produced separately by the live packet
//! reconstruction stage, which follows the durable journals rather than
//! receiving audio from this consumer.

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

use crate::{
    artifacts::{
        EVENT_JOURNAL_FILE_NAME, PACKET_JOURNAL_FILE_NAME, PARTICIPANT_SNAPSHOT_FILE_NAME,
        PLAYOUT_JOURNAL_FILE_NAME, TRACK_DIRECTORY_NAME,
    },
    diagnostics::{DecodedFrame, OptionalDiagnosticWriter, TrackSummary},
    journal::{self, PacketRecord},
    live_flac::{LiveReconstruction, LiveReport},
    operation_lease::SessionOperationLease,
    participants::ParticipantContext,
    playout::{self, OpusPayloadBounds, PlayoutDecision, PlayoutRecord, RoutingStamp},
    reconstruction::{ArrivalClock, describe_track, scan_attribution},
    session::{self, NewSession, SessionEvent, WorkflowState},
    track_manifest::{TrackManifest, TrackState},
};

const QUEUE_CAPACITY: usize = 4096;
const WRITER_BUFFER_CAPACITY: usize = 256 * 1024;
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);
const DURABILITY_SYNC_INTERVAL: Duration = Duration::from_secs(30);

/// Decrypted RTP evidence copied out of a Songbird callback.
///
/// Payload bounds locate the Opus frame within `packet`; the complete packet is
/// retained because it is part of the recoverable recording authority.
pub(crate) struct CapturedPacket {
    pub(crate) ssrc: u32,
    pub(crate) sequence: u16,
    pub(crate) timestamp: u32,
    pub(crate) payload_start: u32,
    pub(crate) payload_end: u32,
    pub(crate) packet: Vec<u8>,
}

#[derive(Clone)]
/// Non-blocking callback-side handle for the authoritative capture queue.
pub(crate) struct CaptureSender {
    sender: mpsc::Sender<CaptureRecord>,
    metrics: Arc<ProducerMetrics>,
    session_start: Instant,
}

/// Owns capture shutdown, the consumer task and the live reconstruction for
/// one recording session.
///
/// Dropping a sender is not the normal stop protocol: `stop` closes the queue,
/// drains accepted records, completes reconstruction and publishes outcomes.
pub(crate) struct CaptureDrain {
    lease: Arc<SessionOperationLease>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<ConsumerSummary>>,
    reconstruction: LiveReconstruction,
    metrics: Arc<ProducerMetrics>,
    session_directory: PathBuf,
}

#[derive(Default)]
/// Callback-side counters are atomic because several Songbird event handlers
/// may submit records concurrently.
struct ProducerMetrics {
    accepted: AtomicU64,
    full_drops: AtomicU64,
    closed_drops: AtomicU64,
    packet_drops: AtomicU64,
    event_drops: AtomicU64,
    playout_drops: AtomicU64,
    audio_drops: AtomicU64,
    high_water: AtomicUsize,
}

#[derive(Default)]
/// Consumer-owned accounting used for the shutdown integrity report.
struct ConsumerSummary {
    records: u64,
    playout_failure: Option<String>,
    packet_records: u64,
    event_records: u64,
    playout_records: u64,
    audio_frames: u64,
    audio_samples: u64,
    packet_bytes: u64,
    stream_tails: HashMap<u32, (u16, u32)>,
    diagnostic_tracks: Vec<TrackSummary>,
    diagnostic_failures: u64,
    checkpoints: u64,
    durability_syncs: u64,
}

#[derive(Debug, Eq, PartialEq)]
/// Durable disposition returned to the top-level recording orchestrator.
pub(crate) enum RecordingOutcome {
    ReadyForTranscription,
    AwaitingOperator { incomplete_users: Vec<u64> },
}

enum CaptureRecord {
    // Packet and event records are recording authority. Playout decisions and
    // their decoded PCM are retained real-time evidence and diagnostics only.
    Packet(PacketRecord),
    Event(SessionEvent),
    Playout {
        record: PlayoutRecord,
        elapsed_nanos: u64,
        samples: Option<Vec<i16>>,
    },
}

struct SessionDirectoryGuard {
    path: Option<PathBuf>,
}

pub(crate) fn start(
    output_directory: &Path,
    guild_id: &str,
    channel_id: &str,
    configuration_version: u32,
    participants: &ParticipantContext,
    diagnostic_wav: bool,
) -> io::Result<(CaptureSender, CaptureDrain)> {
    let (session_directory, started_at_unix_millis) = create_session_directory(output_directory)?;
    start_in_session_directory(
        SessionDirectoryGuard::new(session_directory),
        started_at_unix_millis,
        guild_id,
        channel_id,
        configuration_version,
        participants,
        diagnostic_wav,
    )
}

fn start_in_session_directory(
    session_directory: SessionDirectoryGuard,
    started_at_unix_millis: u64,
    guild_id: &str,
    channel_id: &str,
    configuration_version: u32,
    participants: &ParticipantContext,
    diagnostic_wav: bool,
) -> io::Result<(CaptureSender, CaptureDrain)> {
    // Session publication is the startup commit point. Everything which can
    // fail synchronously is initialised first; the armed guard removes the
    // directory if publication never succeeds.
    let session_id = session_directory
        .path()
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| io::Error::other("capture session directory has no valid UTF-8 name"))?
        .to_owned();

    let packets_path = session_directory.path().join(PACKET_JOURNAL_FILE_NAME);
    let packets_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&packets_path)?;
    let mut packet_writer = BufWriter::with_capacity(WRITER_BUFFER_CAPACITY, packets_file);
    journal::write_file_header(&mut packet_writer)?;
    let events_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(session_directory.path().join(EVENT_JOURNAL_FILE_NAME))?;
    let event_writer = BufWriter::new(events_file);
    let playout_writer =
        PlayoutEvidence::open(&session_directory.path().join(PLAYOUT_JOURNAL_FILE_NAME));
    let diagnostic_writer =
        OptionalDiagnosticWriter::new(session_directory.path(), diagnostic_wav)?;
    fs::create_dir(session_directory.path().join(TRACK_DIRECTORY_NAME))?;

    packet_writer.flush()?;
    packet_writer.get_ref().sync_data()?;
    event_writer.get_ref().sync_data()?;

    // Acquire exclusive ownership before publishing the recording state.
    let lease = Arc::new(
        SessionOperationLease::acquire(session_directory.path()).map_err(io::Error::other)?,
    );
    session::SessionStore::create(
        session_directory.path(),
        NewSession {
            session_id: &session_id,
            started_at_unix_millis,
            configuration_version,
            guild_id,
            channel_id,
            participants,
        },
    )?;
    // The journal headers are durable, so the stage can follow them at once.
    let reconstruction = LiveReconstruction::start(
        session_directory.path(),
        participants.discord_user_ids().collect(),
    );

    let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
    let (stop, stop_receiver) = oneshot::channel();
    let metrics = Arc::new(ProducerMetrics::default());
    let consumer_lease = Arc::clone(&lease);
    let task = tokio::spawn(async move {
        let _lease = consumer_lease;
        consume(
            receiver,
            stop_receiver,
            packet_writer,
            event_writer,
            playout_writer,
            diagnostic_writer,
        )
        .await
    });
    let session_directory = session_directory.disarm();

    Ok((
        CaptureSender {
            sender,
            metrics: Arc::clone(&metrics),
            session_start: Instant::now(),
        },
        CaptureDrain {
            lease,
            stop,
            task,
            reconstruction,
            metrics,
            session_directory,
        },
    ))
}

impl SessionDirectoryGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("session directory guard is always armed while borrowed")
    }

    fn disarm(mut self) -> PathBuf {
        self.path
            .take()
            .expect("session directory guard can only be disarmed once")
    }
}

impl Drop for SessionDirectoryGuard {
    fn drop(&mut self) {
        let Some(path) = self.path.take() else {
            return;
        };
        if let Err(error) = fs::remove_dir_all(&path) {
            eprintln!(
                "failed to remove incomplete capture session directory {}: {error}",
                path.display()
            );
        }
    }
}

impl CaptureSender {
    pub(crate) async fn consumer_closed(&self) {
        self.sender.closed().await;
    }

    /// Submit decrypted packet evidence without waiting for queue capacity.
    pub(crate) fn try_send(&self, packet: CapturedPacket) {
        let arrival_nanos_since_session_start =
            u64::try_from(self.session_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.try_send_record(CaptureRecord::Packet(PacketRecord {
            arrival_nanos_since_session_start,
            ssrc: packet.ssrc,
            sequence: packet.sequence,
            timestamp: packet.timestamp,
            payload_start: packet.payload_start,
            payload_end: packet.payload_end,
            // Assigned at the consumer's ordering point.
            event_position: None,
            packet: packet.packet,
        }));
    }

    /// Record Songbird's transport-to-user mapping evidence.
    pub(crate) fn try_send_speaker_mapping(
        &self,
        ssrc: u32,
        user_id: Option<String>,
        speaking_bits: u8,
    ) {
        let elapsed_nanos =
            u64::try_from(self.session_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.try_send_record(CaptureRecord::Event(SessionEvent::speaker_mapping(
            elapsed_nanos,
            ssrc,
            user_id,
            speaking_bits,
        )));
    }

    /// Record gateway identity evidence independently of SSRC mapping timing.
    pub(crate) fn try_send_user_identity(
        &self,
        discord_user_id: u64,
        server_display_name: Option<String>,
        global_display_name: Option<String>,
        username: String,
    ) {
        let elapsed_nanos =
            u64::try_from(self.session_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.try_send_record(CaptureRecord::Event(SessionEvent::user_identity(
            elapsed_nanos,
            discord_user_id.to_string(),
            server_display_name,
            global_display_name,
            username,
        )));
    }

    /// Revoke every live SSRC mapping for a user who left the voice channel.
    pub(crate) fn try_send_user_disconnected(&self, discord_user_id: u64) {
        let elapsed_nanos =
            u64::try_from(self.session_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.try_send_record(CaptureRecord::Event(SessionEvent::user_disconnected(
            elapsed_nanos,
            discord_user_id.to_string(),
        )));
    }

    /// Submit a playout decision and its optional decoded mono PCM atomically.
    /// This is real-time evidence; it does not determine archived audio.
    pub(crate) fn try_send_playout(
        &self,
        tick: u64,
        ssrc: u32,
        packet: Option<(u16, u32, Option<OpusPayloadBounds>)>,
        samples: Option<Vec<i16>>,
    ) {
        let elapsed_nanos =
            u64::try_from(self.session_start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let decoded_samples = samples.as_ref().map_or(0, |pcm| pcm.len() as u32);
        let decision = match packet {
            Some((sequence, timestamp, opus_payload)) => PlayoutDecision::Packet {
                sequence,
                timestamp,
                opus_payload,
            },
            None => PlayoutDecision::Loss,
        };
        self.try_send_record(CaptureRecord::Playout {
            record: PlayoutRecord {
                tick,
                ssrc,
                decision,
                decoded_samples,
                routing: None,
            },
            elapsed_nanos,
            samples,
        });
    }

    fn try_send_record(&self, record: CaptureRecord) {
        // A rejected playout record loses real-time evidence and, when
        // present, decoded PCM. Count both categories, but only one queue drop.
        let is_packet = matches!(&record, CaptureRecord::Packet(_));
        let is_event = matches!(&record, CaptureRecord::Event(_));
        let is_playout = matches!(&record, CaptureRecord::Playout { .. });
        let is_audio = matches!(
            &record,
            CaptureRecord::Playout {
                samples: Some(_),
                ..
            }
        );
        let depth_after_send = self.sender.max_capacity() - self.sender.capacity() + 1;

        let rejected = match self.sender.try_send(record) {
            Ok(()) => {
                self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .high_water
                    .fetch_max(depth_after_send, Ordering::Relaxed);
                false
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.metrics.full_drops.fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .high_water
                    .fetch_max(self.sender.max_capacity(), Ordering::Relaxed);
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.metrics.closed_drops.fetch_add(1, Ordering::Relaxed);
                true
            }
        };
        if rejected {
            for (applies, counter) in [
                (is_packet, &self.metrics.packet_drops),
                (is_event, &self.metrics.event_drops),
                (is_playout, &self.metrics.playout_drops),
                (is_audio, &self.metrics.audio_drops),
            ] {
                if applies {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

impl CaptureDrain {
    pub(crate) fn session_directory(&self) -> &Path {
        &self.session_directory
    }

    /// Drain capture, finish reconstruction and publish the workflow result.
    pub(crate) async fn stop(self) -> io::Result<RecordingOutcome> {
        self.stop_inner(None).await
    }

    /// Drain after a fault outside capture, preserving that orchestration
    /// evidence in the same durable workflow result.
    pub(crate) async fn stop_after_failure(
        self,
        kind: &'static str,
        message: String,
    ) -> io::Result<RecordingOutcome> {
        self.stop_inner(Some((kind, message))).await
    }

    async fn stop_inner(
        self,
        external_failure: Option<(&'static str, String)>,
    ) -> io::Result<RecordingOutcome> {
        let Self {
            lease: _lease,
            stop,
            task,
            reconstruction,
            metrics,
            session_directory,
        } = self;
        let _ = stop.send(());

        let consumer = task.await;
        // The consumer has stopped, so the journals can no longer grow. On
        // success they are flushed and synchronised; on failure the stage
        // reports whatever incomplete evidence it finds.
        let live = reconstruction.finish().await;
        match consumer {
            Ok(Ok(summary)) => {
                if let Some(message) = &summary.playout_failure {
                    session::SessionStore::load(&session_directory)?.record_failure(
                        unix_millis_now()?,
                        "playout_evidence_io",
                        message,
                    )?;
                }
                let outcome =
                    finalize_recording(&session_directory, &metrics, &live, external_failure);
                Self::report(&metrics, &summary, &live, &session_directory);
                match outcome {
                    Ok(outcome) => Ok(outcome),
                    Err(error) => {
                        let message = format!("recording finalisation failed: {error}");
                        mark_failed_drain(&session_directory, "recording_finalization", &message)?;
                        Err(io::Error::new(error.kind(), message))
                    }
                }
            }
            Ok(Err(error)) => {
                let message = format!("capture writer failed: {error}");
                mark_failed_drain(&session_directory, "capture_consumer", &message)?;
                Err(io::Error::new(error.kind(), message))
            }
            Err(error) => {
                let message = format!("capture consumer task failed: {error}");
                mark_failed_drain(&session_directory, "capture_consumer_task", &message)?;
                Err(io::Error::other(message))
            }
        }
    }

    fn report(
        metrics: &ProducerMetrics,
        summary: &ConsumerSummary,
        live: &LiveReport,
        session_directory: &Path,
    ) {
        println!(
            "Capture queue: {} records accepted, {} consumed ({} packets, {} events, \
             {} playout decisions, {} audio frames), {} full drops, {} closed drops, \
             {} packet drops, {} event drops, {} playout drops, {} audio drops, \
             high-water {}/{}, {} packet bytes and {} playout audio samples consumed.",
            metrics.accepted.load(Ordering::Relaxed),
            summary.records,
            summary.packet_records,
            summary.event_records,
            summary.playout_records,
            summary.audio_frames,
            metrics.full_drops.load(Ordering::Relaxed),
            metrics.closed_drops.load(Ordering::Relaxed),
            metrics.packet_drops.load(Ordering::Relaxed),
            metrics.event_drops.load(Ordering::Relaxed),
            metrics.playout_drops.load(Ordering::Relaxed),
            metrics.audio_drops.load(Ordering::Relaxed),
            metrics.high_water.load(Ordering::Relaxed),
            QUEUE_CAPACITY,
            summary.packet_bytes,
            summary.audio_samples,
        );
        println!("Session files written to {}.", session_directory.display());
        println!(
            "Capture durability: {} structural checkpoints, {} storage syncs.",
            summary.checkpoints, summary.durability_syncs
        );
        if summary.diagnostic_failures > 0 {
            eprintln!(
                "Diagnostic WAV was abandoned after {} isolated failures.",
                summary.diagnostic_failures
            );
        }
        println!(
            "Packet reconstruction: {} packets ({} journal bytes) read, maximum backlog {} bytes, \
             drained {:.3}s after capture stopped.",
            live.packets,
            live.packet_bytes,
            live.max_backlog_bytes,
            live.drain.as_secs_f64(),
        );
        match &live.result {
            Ok(outcome) => {
                for track in &outcome.tracks {
                    let stats = &track.reconstruction;
                    println!(
                        "Track user {}: {} packets decoded, {} invalid, {} late, {} runs \
                         ({} delayed), {} samples, source SSRCs {:?}{}.",
                        track.discord_user_id,
                        stats.decoded_packets,
                        stats.invalid_packets,
                        stats.late_packets,
                        stats.segments.len(),
                        stats.delayed_runs,
                        track.length_samples,
                        track.source_ssrcs,
                        track
                            .failure
                            .as_ref()
                            .map(|failure| format!("; FAILED: {failure}"))
                            .unwrap_or_default(),
                    );
                }
                if let Some(unattributed) = outcome.unattributed_description() {
                    eprintln!("Unattributed packets remain for {unattributed}.");
                }
            }
            Err(error) => eprintln!("Live packet reconstruction failed: {error}"),
        }

        let mut streams = summary.stream_tails.iter().collect::<Vec<_>>();
        streams.sort_unstable_by_key(|(ssrc, _)| **ssrc);
        for (ssrc, (sequence, timestamp)) in streams {
            println!(
                "Capture consumer SSRC {ssrc}: last sequence {sequence}, \
                 last RTP timestamp {timestamp}."
            );
        }

        for track in &summary.diagnostic_tracks {
            println!(
                "Diagnostic WAV SSRC {}: {}, first tick {}, {} frames, {} source samples, \
                 {} inserted silence samples, {} nonstandard frames.",
                track.ssrc,
                track.path.display(),
                track.first_tick,
                track.frames,
                track.source_samples,
                track.inserted_silence_samples,
                track.nonstandard_frames,
            );
        }
    }
}

/// Failure of optional realtime evidence must never close packet ingress.
struct PlayoutEvidence {
    writer: Option<BufWriter<File>>,
    failure: Option<String>,
}

impl PlayoutEvidence {
    fn open(path: &Path) -> Self {
        let result = (|| -> io::Result<_> {
            let file = OpenOptions::new().write(true).create_new(true).open(path)?;
            let mut writer = BufWriter::with_capacity(WRITER_BUFFER_CAPACITY, file);
            playout::write_file_header(&mut writer)?;
            flush_and_sync(&mut writer)?;
            Ok(writer)
        })();
        match result {
            Ok(writer) => Self {
                writer: Some(writer),
                failure: None,
            },
            Err(error) => Self {
                writer: None,
                failure: Some(error.to_string()),
            },
        }
    }

    fn attempt(&mut self, operation: impl FnOnce(&mut BufWriter<File>) -> io::Result<()>) {
        if let Some(writer) = self.writer.as_mut() {
            if let Err(error) = operation(writer) {
                eprintln!("Playout evidence stopped: {error}");
                self.failure = Some(error.to_string());
                self.writer = None;
            }
        }
    }
}

async fn consume(
    mut receiver: mpsc::Receiver<CaptureRecord>,
    mut stop: oneshot::Receiver<()>,
    mut packet_writer: BufWriter<File>,
    mut event_writer: BufWriter<File>,
    mut playout_writer: PlayoutEvidence,
    mut diagnostic_writer: OptionalDiagnosticWriter,
) -> io::Result<ConsumerSummary> {
    let mut summary = ConsumerSummary::default();
    let mut checkpoint_interval = time::interval_at(
        time::Instant::now() + CHECKPOINT_INTERVAL,
        CHECKPOINT_INTERVAL,
    );
    checkpoint_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut durability_sync_interval = time::interval_at(
        time::Instant::now() + DURABILITY_SYNC_INTERVAL,
        DURABILITY_SYNC_INTERVAL,
    );
    durability_sync_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    let result = async {
        loop {
            tokio::select! {
                // Shutdown wins once requested, then closes and drains the
                // accepted record set before the journals are finalised.
                biased;

                _ = &mut stop => {
                    receiver.close();
                    while let Some(record) = receiver.recv().await {
                        write_and_observe(
                            &mut packet_writer,
                            &mut event_writer,
                            &mut playout_writer,
                            &mut diagnostic_writer,
                            &mut summary,
                            record,
                        )?;
                    }
                    return finish(
                        packet_writer,
                        event_writer,
                        playout_writer,
                        diagnostic_writer,
                        summary,
                    );
                }
                _ = checkpoint_interval.tick() => {
                    // Flushing also publishes complete records to the live
                    // reconstruction stage, which follows the journal files.
                    checkpoint(
                        &mut packet_writer,
                        &mut event_writer,
                        &mut playout_writer,
                        &mut diagnostic_writer,
                    )?;
                    summary.checkpoints += 1;
                }
                _ = durability_sync_interval.tick() => {
                    sync_data(
                        &packet_writer,
                        &event_writer,
                        &mut playout_writer,
                        &mut diagnostic_writer,
                    )?;
                    summary.durability_syncs += 1;
                }
                record = receiver.recv() => {
                    match record {
                        Some(record) => write_and_observe(
                            &mut packet_writer,
                            &mut event_writer,
                            &mut playout_writer,
                            &mut diagnostic_writer,
                            &mut summary,
                            record,
                        )?,
                        None => {
                            return finish(
                                packet_writer,
                                event_writer,
                                playout_writer,
                                diagnostic_writer,
                                summary,
                            );
                        }
                    }
                }
            }
        }
    }
    .await;
    // Even on an early writer error, close ingress so orchestration wakes.
    receiver.close();
    result
}

fn write_and_observe(
    packet_writer: &mut BufWriter<File>,
    event_writer: &mut BufWriter<File>,
    playout_writer: &mut PlayoutEvidence,
    diagnostic_writer: &mut OptionalDiagnosticWriter,
    summary: &mut ConsumerSummary,
    record: CaptureRecord,
) -> io::Result<()> {
    // This function is the ordering point. Each packet records how many
    // events preceded it, which is the order packet reconstruction replays.
    summary.records += 1;

    match record {
        CaptureRecord::Packet(mut record) => {
            record.event_position = Some(summary.event_records);
            journal::write_record(packet_writer, &record)?;
            summary.observe_packet(record);
        }
        CaptureRecord::Event(event) => {
            validate_event_identity(&event)?;
            session::write_event(event_writer, &event)?;
            flush_and_sync(event_writer)?;
            summary.event_records += 1;
        }
        CaptureRecord::Playout {
            mut record,
            elapsed_nanos,
            samples,
        } => {
            record.routing = Some(RoutingStamp {
                elapsed_nanos,
                event_position: summary.event_records,
            });
            playout_writer.attempt(|writer| playout::write_record(writer, &record));
            summary.playout_records += 1;

            let Some(samples) = samples else {
                return Ok(());
            };
            let frame = DecodedFrame {
                elapsed_nanos,
                tick: record.tick,
                ssrc: record.ssrc,
                samples,
            };
            summary.audio_samples += frame.samples.len() as u64;
            summary.audio_frames += 1;
            if let Err(error) = diagnostic_writer.write_frame(&frame) {
                summary.diagnostic_failures += 1;
                eprintln!("Diagnostic WAV abandoned; authoritative capture continues: {error}");
            }
        }
    }

    Ok(())
}

/// Identity evidence with an unusable Discord ID cannot be replayed, so it
/// is a consumer fault rather than a record to journal.
fn validate_event_identity(event: &SessionEvent) -> io::Result<()> {
    let user_id = match event {
        SessionEvent::SpeakerMapping { user_id, .. } => user_id.as_deref(),
        SessionEvent::UserIdentity { user_id, .. }
        | SessionEvent::UserDisconnected { user_id, .. } => Some(user_id.as_str()),
        SessionEvent::UnresolvedSsrcAbandoned { .. } => None,
    };
    if let Some(user_id) = user_id {
        if user_id.parse::<u64>().ok().filter(|id| *id != 0).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("identity event contains invalid Discord user ID {user_id:?}"),
            ));
        }
    }
    Ok(())
}

fn checkpoint(
    packet_writer: &mut BufWriter<File>,
    event_writer: &mut BufWriter<File>,
    playout_writer: &mut PlayoutEvidence,
    diagnostic_writer: &mut OptionalDiagnosticWriter,
) -> io::Result<()> {
    // Checkpoints flush language/runtime buffers; the less frequent sync pass
    // separately asks storage to make those bytes durable. Events are flushed
    // before packets so a reader never sees a packet before its events.
    event_writer.flush()?;
    packet_writer.flush()?;
    playout_writer.attempt(Write::flush);
    if let Err(error) = diagnostic_writer.checkpoint() {
        eprintln!("Diagnostic WAV checkpoint failed and diagnostics were abandoned: {error}");
    }
    Ok(())
}

fn sync_data(
    packet_writer: &BufWriter<File>,
    event_writer: &BufWriter<File>,
    playout_writer: &mut PlayoutEvidence,
    diagnostic_writer: &mut OptionalDiagnosticWriter,
) -> io::Result<()> {
    event_writer.get_ref().sync_data()?;
    packet_writer.get_ref().sync_data()?;
    playout_writer.attempt(|writer| writer.get_ref().sync_data());
    if let Err(error) = diagnostic_writer.sync_data() {
        eprintln!("Diagnostic WAV sync failed and diagnostics were abandoned: {error}");
    }
    Ok(())
}

fn finish(
    mut packet_writer: BufWriter<File>,
    mut event_writer: BufWriter<File>,
    mut playout_writer: PlayoutEvidence,
    diagnostic_writer: OptionalDiagnosticWriter,
    mut summary: ConsumerSummary,
) -> io::Result<ConsumerSummary> {
    flush_and_sync(&mut event_writer)?;
    flush_and_sync(&mut packet_writer)?;
    playout_writer.attempt(flush_and_sync);
    summary.playout_failure = playout_writer.failure;
    match diagnostic_writer.finalize() {
        Ok(tracks) => summary.diagnostic_tracks = tracks,
        Err(error) => {
            summary.diagnostic_failures += 1;
            eprintln!(
                "Diagnostic WAV finalisation failed; authoritative capture remains valid: {error}"
            );
        }
    }
    Ok(summary)
}

fn flush_and_sync(writer: &mut BufWriter<File>) -> io::Result<()> {
    writer.flush()?;
    writer.get_ref().sync_data()
}

fn finalize_recording(
    session_directory: &Path,
    metrics: &ProducerMetrics,
    live: &LiveReport,
    external_failure: Option<(&'static str, String)>,
) -> io::Result<RecordingOutcome> {
    let mut session_store = session::SessionStore::load(session_directory)?;
    let participants =
        ParticipantContext::load(&session_directory.join(PARTICIPANT_SNAPSHOT_FILE_NAME))
            .map_err(io::Error::other)?;
    if participants.format_version() != session_store.record().files.participants.format {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "participant snapshot format does not match session.json",
        ));
    }
    let stopped_at = unix_millis_now()?;
    if let Some((kind, message)) = &external_failure {
        session_store.record_failure(stopped_at, *kind, message)?;
    }

    let full_drops = metrics.full_drops.load(Ordering::Relaxed);
    let closed_drops = metrics.closed_drops.load(Ordering::Relaxed);
    let packet_drops = metrics.packet_drops.load(Ordering::Relaxed);
    let event_drops = metrics.event_drops.load(Ordering::Relaxed);
    let playout_drops = metrics.playout_drops.load(Ordering::Relaxed);
    let audio_drops = metrics.audio_drops.load(Ordering::Relaxed);
    let capture_queue_fault = full_drops > 0 || closed_drops > 0;
    // Packet, event and playout records are mutually exclusive. Decoded audio
    // is a subset of playout, not another queue record.
    let classified = packet_drops
        .checked_add(event_drops)
        .and_then(|n| n.checked_add(playout_drops));
    let consistent = classified.is_some()
        && classified == full_drops.checked_add(closed_drops)
        && audio_drops <= playout_drops;
    let authoritative_loss = !consistent || packet_drops > 0 || event_drops > 0;
    if capture_queue_fault {
        // Lost playout evidence affects neither archived audio nor success.
        let kind = if authoritative_loss {
            "capture_authoritative_drop"
        } else {
            "playout_evidence_drop"
        };
        session_store.record_failure(
            stopped_at,
            kind,
            format!(
                "capture queue rejected {full_drops} records while full and \
                 {closed_drops} after closure: {packet_drops} packet, {event_drops} event, \
                 {playout_drops} playout (including {audio_drops} decoded-audio); \
                 classification consistent: {consistent}"
            ),
        )?;
    }

    let outcome = match &live.result {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            session_store.record_failure(
                stopped_at,
                "live_reconstruction",
                format!("live packet reconstruction failed: {error}"),
            )?;
            Err(())
        }
    };
    // Without a live outcome, identify the affected users from the journals
    // so every one of them is listed for recovery.
    let fallback;
    let (outcome, reconstruction_failed) = match outcome {
        Ok(outcome) => (outcome, false),
        Err(()) => {
            fallback = scan_attribution(
                session_directory,
                &session_store.record().files,
                ArrivalClock::UNITY,
            )
            .map_err(|error| {
                io::Error::other(format!(
                    "live reconstruction failed and the journals could not be scanned: {error:#}"
                ))
            })?;
            (&fallback, true)
        }
    };
    if let Some(unattributed) = outcome.unattributed_description() {
        session_store.record_failure(
            stopped_at,
            "unattributed_packets",
            format!("packets have no positive Discord user attribution: {unattributed}"),
        )?;
    }

    let mut descriptions = Vec::with_capacity(outcome.tracks.len());
    for track in &outcome.tracks {
        let user_id = track.discord_user_id;
        let mut reason = None;
        if reconstruction_failed {
            reason = Some("live_reconstruction".to_owned());
        } else if let Some(failure) = &track.failure {
            reason = Some("encoder_error".to_owned());
            session_store.record_failure(
                stopped_at,
                "live_flac_encoder",
                format!("live FLAC track for Discord user {user_id} is incomplete: {failure}"),
            )?;
        } else if track.no_decodable_audio() {
            // Explicit manifest entry, with packet evidence and no FLAC path.
        } else if !track.written {
            reason = Some("missing_track_result".to_owned());
            session_store.record_failure(
                stopped_at,
                "live_flac_finalization",
                format!("live FLAC track for Discord user {user_id} had no writer result"),
            )?;
        } else if let Err(error) = publish_track(session_directory, user_id) {
            reason = Some("finalization_error".to_owned());
            session_store.record_failure(
                stopped_at,
                "live_flac_finalization",
                format!(
                    "live FLAC track for Discord user {user_id} could not be published: {error}"
                ),
            )?;
        }
        descriptions.push(describe_track(track, &participants, reason));
    }

    let manifest = TrackManifest::new_packet_reconstructed(
        session_store.record().session_id.clone(),
        outcome.provenance.clone(),
        descriptions,
    );
    if let Err(error) = manifest.write(session_directory) {
        let message = format!("failed to publish track manifest: {error}");
        session_store.record_failure(stopped_at, "track_manifest", &message)?;
        mark_store_awaiting_operator(&mut session_store, stopped_at)?;
        return Err(io::Error::new(error.kind(), message));
    }

    let incomplete_users = manifest
        .tracks
        .iter()
        .filter(|track| track.state == TrackState::Incomplete)
        .map(|track| track.user_id())
        .collect::<Vec<_>>();
    let recording_fault = (capture_queue_fault && authoritative_loss)
        || external_failure.is_some()
        || reconstruction_failed
        || !outcome.unattributed.is_empty()
        || !incomplete_users.is_empty();

    if recording_fault {
        session_store.record_checkpoint(stopped_at, "recording_finalized_incomplete")?;
        mark_store_awaiting_operator(&mut session_store, stopped_at)?;
        Ok(RecordingOutcome::AwaitingOperator { incomplete_users })
    } else {
        session_store.record_checkpoint(stopped_at, "recording_finalized_clean")?;
        session_store.transition(WorkflowState::RecordedClean, stopped_at)?;
        session_store.transition(WorkflowState::ReadyForTranscription, stopped_at)?;
        Ok(RecordingOutcome::ReadyForTranscription)
    }
}

fn publish_track(session_directory: &Path, discord_user_id: u64) -> io::Result<()> {
    let track_directory = session_directory.join(TRACK_DIRECTORY_NAME);
    let part_path = track_directory.join(format!("user-{discord_user_id}.flac.part"));
    let final_path = track_directory.join(format!("user-{discord_user_id}.flac"));
    if final_path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("final track already exists at {}", final_path.display()),
        ));
    }

    fs::rename(&part_path, &final_path)?;
    if let Err(error) = File::open(&track_directory)?.sync_all() {
        // A failed directory sync cannot support the `.flac` completeness
        // promise. Put the file back under its incomplete name where possible.
        let rollback = fs::rename(&final_path, &part_path)
            .and_then(|()| File::open(&track_directory)?.sync_all());
        return Err(match rollback {
            Ok(()) => error,
            Err(rollback_error) => io::Error::other(format!(
                "track directory sync failed: {error}; rollback also failed: {rollback_error}"
            )),
        });
    }
    Ok(())
}

fn mark_failed_drain(session_directory: &Path, kind: &str, message: &str) -> io::Result<()> {
    let mut session_store = session::SessionStore::load(session_directory)?;
    if session_store.record().state == WorkflowState::AwaitingOperator {
        return Ok(());
    }
    let stopped_at = unix_millis_now()?;
    session_store.record_failure(stopped_at, kind, message)?;
    match session_store.record().state {
        WorkflowState::Recording => mark_store_awaiting_operator(&mut session_store, stopped_at),
        WorkflowState::RecordedIncomplete => {
            session_store.transition(WorkflowState::AwaitingOperator, stopped_at)
        }
        WorkflowState::RecordedClean => {
            session_store.transition(WorkflowState::AwaitingOperator, stopped_at)
        }
        // A failure after a later state was durably published is still returned
        // to orchestration and recorded, but cannot invent an unapproved
        // backwards state transition.
        _ => Ok(()),
    }
}

fn mark_store_awaiting_operator(
    session_store: &mut session::SessionStore,
    stopped_at: u64,
) -> io::Result<()> {
    session_store.transition(WorkflowState::RecordedIncomplete, stopped_at)?;
    session_store.transition(WorkflowState::AwaitingOperator, stopped_at)
}

fn unix_millis_now() -> io::Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| {
                io::Error::other(format!("system clock precedes Unix epoch: {error}"))
            })?
            .as_millis(),
    )
    .map_err(|_| io::Error::other("current Unix timestamp does not fit in u64"))
}

impl ConsumerSummary {
    fn observe_packet(&mut self, record: PacketRecord) {
        self.packet_records += 1;
        self.packet_bytes += record.packet.len() as u64;
        self.stream_tails
            .insert(record.ssrc, (record.sequence, record.timestamp));
    }
}

fn create_session_directory(output_directory: &Path) -> io::Result<(PathBuf, u64)> {
    // Millisecond IDs are readable but not assumed unique. Bounded suffixing
    // handles simultaneous/repeated allocation without overwriting a session.
    fs::create_dir_all(output_directory)?;

    let unix_millis = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| {
                io::Error::other(format!("system clock precedes Unix epoch: {error}"))
            })?
            .as_millis(),
    )
    .map_err(|_| io::Error::other("current Unix timestamp does not fit in u64"))?;

    for suffix in 0..1000 {
        let name = if suffix == 0 {
            format!("session-{unix_millis}")
        } else {
            format!("session-{unix_millis}-{suffix}")
        };
        let session_directory = output_directory.join(name);

        match fs::create_dir(&session_directory) {
            Ok(()) => return Ok((session_directory, unix_millis)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a unique capture session directory",
    ))
}

#[cfg(test)]
mod tests {
    use std::{env, process};

    use crate::{
        journal::{ReadRecord, read_file_header, read_record},
        playout::{
            PlayoutDecision, ReadRecord as ReadPlayoutRecord,
            read_file_header as read_playout_file_header, read_record as read_playout_record,
        },
        reconstruction::{
            ReconstructionSettings, Reconstructor, reconstruct_session,
            tests::{memory_sinks, opus_frames},
        },
    };

    use super::*;

    fn packet(sequence: u16) -> CapturedPacket {
        CapturedPacket {
            ssrc: 123,
            sequence,
            timestamp: u32::from(sequence) * 960,
            payload_start: 12,
            payload_end: 16,
            packet: vec![
                0x80, 0x78, 0, 0, 0, 0, 0, 0, 0, 0, 0, 123, 0x01, 0x02, 0x03, 0x04,
            ],
        }
    }

    /// A packet whose RTP header agrees with its metadata and whose payload
    /// is a real Opus frame.
    fn opus_packet(ssrc: u32, sequence: u16, payload: &[u8]) -> CapturedPacket {
        let timestamp = u32::from(sequence) * 960;
        let mut bytes = vec![0x80, 0x78];
        bytes.extend_from_slice(&sequence.to_be_bytes());
        bytes.extend_from_slice(&timestamp.to_be_bytes());
        bytes.extend_from_slice(&ssrc.to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&[0xaa; 20]);
        CapturedPacket {
            ssrc,
            sequence,
            timestamp,
            payload_start: 12,
            payload_end: (12 + payload.len()) as u32,
            packet: bytes,
        }
    }

    fn sender_with_capacity(
        capacity: usize,
    ) -> (
        CaptureSender,
        mpsc::Receiver<CaptureRecord>,
        Arc<ProducerMetrics>,
    ) {
        let (sender, receiver) = mpsc::channel(capacity);
        let metrics = Arc::new(ProducerMetrics::default());
        (
            CaptureSender {
                sender,
                metrics: Arc::clone(&metrics),
                session_start: Instant::now(),
            },
            receiver,
            metrics,
        )
    }

    fn output_directory(label: &str) -> PathBuf {
        env::temp_dir().join(format!(
            "echoscribe-capture-{label}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn read_flac(path: &Path) -> Vec<i32> {
        let mut reader = flac_codec::decode::FlacSampleReader::open(path).unwrap();
        let mut samples = Vec::new();
        reader.read_to_end(&mut samples).unwrap();
        samples
    }

    #[test]
    fn full_queue_is_counted_without_blocking() {
        let (sender, _receiver, metrics) = sender_with_capacity(1);

        sender.try_send(packet(1));
        sender.try_send(packet(2));

        assert_eq!(metrics.accepted.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.full_drops.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.packet_drops.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.high_water.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn playout_and_pcm_share_one_queue_slot_and_drop_together() {
        let (sender, mut receiver, metrics) = sender_with_capacity(1);

        sender.try_send_playout(10, 123, None, Some(vec![1; 960]));
        sender.try_send_playout(11, 123, None, Some(vec![2; 960]));
        sender.try_send_playout(12, 123, None, None);

        assert_eq!(metrics.accepted.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.full_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.playout_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.audio_drops.load(Ordering::Relaxed), 1);
        let CaptureRecord::Playout {
            record, samples, ..
        } = receiver.try_recv().unwrap()
        else {
            panic!("expected combined playout and PCM record");
        };
        assert_eq!(record.tick, 10);
        assert_eq!(record.decoded_samples, 960);
        assert_eq!(samples.unwrap(), vec![1; 960]);
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn packet_and_event_drops_are_classified_for_both_rejection_modes() {
        let (sender, receiver, metrics) = sender_with_capacity(1);
        sender.try_send(packet(1));
        sender.try_send(packet(2));
        sender.try_send_speaker_mapping(123, Some("789".to_owned()), 1);
        drop(receiver);
        sender.try_send(packet(3));
        sender.try_send_speaker_mapping(123, Some("789".to_owned()), 1);
        assert_eq!(metrics.full_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.closed_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.packet_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.event_drops.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.playout_drops.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.audio_drops.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn closed_queue_is_counted_without_panicking() {
        let (sender, receiver, metrics) = sender_with_capacity(1);
        drop(receiver);

        sender.try_send(packet(1));

        assert_eq!(metrics.accepted.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.closed_drops.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn journal_initialisation_failure_removes_unpublished_session() {
        let output_directory = output_directory("start-failure");
        let session_directory = output_directory.join("session-1000");
        fs::create_dir_all(&session_directory).unwrap();
        fs::write(
            session_directory.join(EVENT_JOURNAL_FILE_NAME),
            b"collision",
        )
        .unwrap();
        let participants = ParticipantContext::empty_for_test();

        let error = start_in_session_directory(
            SessionDirectoryGuard::new(session_directory.clone()),
            1000,
            "123",
            "456",
            1,
            &participants,
            false,
        )
        .err()
        .expect("journal initialisation should fail");

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(!session_directory.exists());
        assert!(!output_directory.join("session-1000/session.json").exists());
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn writer_creates_readable_packet_authoritative_session() {
        let output_directory = output_directory("readable");
        fs::create_dir(&output_directory).unwrap();
        let participant_source = output_directory.join("source-participants.toml");
        fs::write(
            &participant_source,
            r#"
version = 2
transcript_name_source = "name"

[participants."789"]
name = "Dr Example"
role = "chair"
"#,
        )
        .unwrap();
        let participants = ParticipantContext::load(&participant_source).unwrap();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, true).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        let frames = opus_frames(1);

        sender.try_send_user_identity(
            789,
            Some("Server name".into()),
            Some("Global name".into()),
            "username".into(),
        );
        sender.try_send_speaker_mapping(123, Some("789".into()), 1);
        sender.try_send(opus_packet(123, 42, &frames[0]));
        sender.try_send_playout(
            10,
            123,
            Some((42, 42 * 960, Some(OpusPayloadBounds { start: 12, end: 16 }))),
            Some(vec![321; crate::diagnostics::SAMPLES_PER_TICK as usize]),
        );
        sender.try_send_user_disconnected(789);
        let outcome = drain.stop().await.unwrap();
        assert_eq!(outcome, RecordingOutcome::ReadyForTranscription);

        let bytes = fs::read(session_path.join(PACKET_JOURNAL_FILE_NAME)).unwrap();
        let mut reader = bytes.as_slice();
        let format = read_file_header(&mut reader).unwrap();
        assert_eq!(format, journal::FORMAT_VERSION);
        let ReadRecord::Record(record) = read_record(&mut reader, format).unwrap() else {
            panic!("expected one packet record");
        };
        assert_eq!(record.ssrc, 123);
        assert_eq!(record.sequence, 42);
        // Identity and mapping events preceded the packet in consumer order.
        assert_eq!(record.event_position, Some(2));
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::EndOfFile
        );

        let bytes = fs::read(session_path.join(PLAYOUT_JOURNAL_FILE_NAME)).unwrap();
        let mut reader = bytes.as_slice();
        let format_version = read_playout_file_header(&mut reader).unwrap();
        let ReadPlayoutRecord::Record(record) =
            read_playout_record(&mut reader, format_version).unwrap()
        else {
            panic!("expected one playout record");
        };
        assert_eq!(record.tick, 10);
        assert!(matches!(record.decision, PlayoutDecision::Packet { .. }));

        let session: serde_json::Value =
            serde_json::from_slice(&fs::read(session_path.join("session.json")).unwrap()).unwrap();
        assert_eq!(
            session["format"],
            crate::session::RECORDING_SESSION_FORMAT_VERSION
        );
        assert_eq!(session["state"], "ready_for_transcription");
        assert_eq!(
            session["files"]["packets"]["format"],
            journal::FORMAT_VERSION
        );
        assert_eq!(
            session["files"]["tracks"]["format"],
            crate::artifacts::PACKET_TRACK_MANIFEST_FORMAT_VERSION
        );
        assert!(session["files"].get("work_items").is_none());
        let participant_snapshot =
            fs::read_to_string(session_path.join("participants.toml")).unwrap();
        assert!(participant_snapshot.contains("transcript_name_source = \"name\""));

        let events = fs::read_to_string(session_path.join("events.ndjson")).unwrap();
        assert_eq!(events.lines().count(), 3);

        // Diagnostics remain raw playout PCM; the routine track is the
        // decoded journal packet placed at its arrival time.
        let mut wav =
            hound::WavReader::open(session_path.join("diagnostics/ssrc-123.wav")).unwrap();
        assert_eq!(wav.samples::<i16>().count(), 960);
        let track_path = session_path.join("tracks/user-789.flac");
        let live_samples = read_flac(&track_path);
        assert!(!session_path.join("tracks/user-789.flac.part").exists());
        let manifest =
            TrackManifest::read(&session_path.join(crate::artifacts::TRACK_MANIFEST_FILE_NAME))
                .unwrap();
        assert_eq!(manifest.format, 3);
        assert_eq!(manifest.tracks.len(), 1);
        let track = &manifest.tracks[0];
        assert_eq!(track.display_name, "Server name");
        assert_eq!(track.role, "chair");
        assert_eq!(track.state, TrackState::Complete);
        assert_eq!(track.source_ssrcs, [123]);
        let reconstruction = track.reconstruction.as_ref().unwrap();
        assert_eq!(reconstruction.decoded_packets, 1);
        assert_eq!(reconstruction.segments.len(), 1);
        assert_eq!(
            reconstruction.segments[0][1] - reconstruction.segments[0][0],
            960
        );
        assert_eq!(live_samples.len() as u64, track.length_samples);
        let provenance = manifest.reconstruction.as_ref().unwrap();
        assert_eq!(provenance.packet_records, 1);
        assert_eq!(provenance.attribution, "event_order");
        assert!(SessionOperationLease::acquire(&session_path).is_ok());

        crate::inspect::run(&session_path).unwrap();
        crate::verify_tracks::run(&session_path).unwrap();
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn optional_playout_sync_failure_preserves_authoritative_journals() {
        use std::os::{fd::OwnedFd, unix::net::UnixStream};
        let dir = output_directory("playout-sync-failed");
        fs::create_dir_all(&dir).unwrap();
        let mut packets = BufWriter::new(File::create(dir.join("packets")).unwrap());
        let mut events = BufWriter::new(File::create(dir.join("events")).unwrap());
        packets.write_all(b"retained packet").unwrap();
        events.write_all(b"retained event").unwrap();
        // A socket accepts the buffered bytes but does not support fsync.
        let (socket, _peer) = UnixStream::pair().unwrap();
        let mut writer = BufWriter::new(File::from(OwnedFd::from(socket)));
        writer.write_all(b"playout").unwrap();
        let optional = PlayoutEvidence {
            writer: Some(writer),
            failure: None,
        };
        let summary = finish(
            packets,
            events,
            optional,
            OptionalDiagnosticWriter::new(&dir, false).unwrap(),
            ConsumerSummary::default(),
        )
        .unwrap();
        assert!(summary.playout_failure.is_some());
        assert_eq!(fs::read(dir.join("events")).unwrap(), b"retained event");
        assert_eq!(fs::read(dir.join("packets")).unwrap(), b"retained packet");
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn archived_audio_ignores_playout_selection_and_matches_offline_replay() {
        let output_directory = output_directory("playout-independent");
        let participants = ParticipantContext::empty_for_test();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        let frames = opus_frames(6);

        sender.try_send_speaker_mapping(123, Some("11".into()), 1);
        for (index, frame) in frames.iter().enumerate() {
            sender.try_send(opus_packet(123, 100 + index as u16, frame));
        }
        // Playout selected only two packets, concealed one loss with an
        // oversized buffer and never selected the rest.
        sender.try_send_playout(0, 123, Some((100, 96_000, None)), Some(vec![5; 960]));
        sender.try_send_playout(1, 123, None, Some(vec![6; 1_920]));
        sender.try_send_playout(2, 123, Some((103, 98_880, None)), Some(vec![7; 960]));
        assert_eq!(
            drain.stop().await.unwrap(),
            RecordingOutcome::ReadyForTranscription
        );

        let manifest =
            TrackManifest::read(&session_path.join(crate::artifacts::TRACK_MANIFEST_FILE_NAME))
                .unwrap();
        let reconstruction = manifest.tracks[0].reconstruction.as_ref().unwrap();
        assert_eq!(reconstruction.decoded_packets, 6);
        assert_eq!(reconstruction.decoded_samples, 6 * 960);
        let live_pcm = read_flac(&session_path.join("tracks/user-11.flac"));

        let session = session::SessionStore::load(&session_path).unwrap();
        let (sinks, offline_tracks) = memory_sinks();
        let offline = reconstruct_session(
            &session_path,
            &session.record().files,
            Reconstructor::new(
                ReconstructionSettings {
                    clock: ArrivalClock::UNITY,
                    packet_journal_format: journal::FORMAT_VERSION,
                },
                Some(sinks),
            ),
        )
        .unwrap();
        assert_eq!(&offline.tracks[0].reconstruction, reconstruction);
        assert_eq!(
            &offline.provenance,
            manifest.reconstruction.as_ref().unwrap()
        );
        let offline_pcm = offline_tracks.lock().unwrap()[&11]
            .0
            .lock()
            .unwrap()
            .clone();
        assert_eq!(
            live_pcm,
            offline_pcm
                .iter()
                .map(|s| i32::from(*s))
                .collect::<Vec<_>>()
        );

        // Work items from the live tracks equal those after a complete
        // offline rebuild of the same journals with the same settings.
        let work_items = |session_path: &Path| {
            let lease = SessionOperationLease::acquire(session_path).unwrap();
            crate::work_items::run_with_lease(session_path, 750, 3_000, &lease).unwrap();
            fs::read_to_string(session_path.join(crate::artifacts::WORK_ITEM_MANIFEST_PATH))
                .unwrap()
        };
        let live_items = work_items(&session_path);
        crate::packet_repair::run(&session_path, None).unwrap();
        let rebuilt =
            TrackManifest::read(&session_path.join(crate::artifacts::TRACK_MANIFEST_FILE_NAME))
                .unwrap();
        assert_eq!(rebuilt, manifest);
        assert_eq!(
            read_flac(&session_path.join("tracks/user-11.flac")),
            live_pcm
        );
        assert_eq!(work_items(&session_path), live_items);
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn unattributed_packets_stop_at_the_operator_boundary() {
        let output_directory = output_directory("unattributed");
        let participants = ParticipantContext::empty_for_test();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        let frames = opus_frames(1);

        sender.try_send(opus_packet(999, 1, &frames[0]));
        let outcome = drain.stop().await.unwrap();

        assert_eq!(
            outcome,
            RecordingOutcome::AwaitingOperator {
                incomplete_users: Vec::new()
            }
        );
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        let failure = &session.record().failures[0];
        assert_eq!(failure.kind, "unattributed_packets");
        assert!(failure.message.contains("SSRC 999 (1 packets)"));
        assert!(crate::continuation::run(&session_path).is_err());
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn live_track_failure_is_durable_and_recoverable_from_journals() {
        let output_directory = output_directory("live-failure");
        let participants = ParticipantContext::empty_for_test();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        let part_path = session_path.join("tracks/user-789.flac.part");
        fs::create_dir(&part_path).unwrap();
        let frames = opus_frames(2);

        sender.try_send_speaker_mapping(123, Some("789".into()), 1);
        sender.try_send(opus_packet(123, 1, &frames[0]));
        sender.try_send(opus_packet(123, 2, &frames[1]));
        let outcome = drain.stop().await.unwrap();
        assert_eq!(
            outcome,
            RecordingOutcome::AwaitingOperator {
                incomplete_users: vec![789]
            }
        );

        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().failures[0].kind, "live_flac_encoder");
        assert!(part_path.is_dir());
        let manifest: TrackManifest =
            serde_json::from_slice(&fs::read(session_path.join("tracks.json")).unwrap()).unwrap();
        assert_eq!(manifest.tracks[0].state, TrackState::Incomplete);
        assert_eq!(manifest.tracks[0].length_samples, 0);
        assert_eq!(manifest.tracks[0].last_contiguous_sample, None);
        assert_eq!(
            manifest.tracks[0].abandonment_reason.as_deref(),
            Some("encoder_error")
        );

        fs::remove_dir(&part_path).unwrap();
        assert!(crate::continuation::run(&session_path).is_err());
        crate::routine_recovery::run(&session_path, &[]).unwrap();
        crate::continuation::run(&session_path).unwrap();
        assert_eq!(
            session::SessionStore::load(&session_path)
                .unwrap()
                .record()
                .state,
            WorkflowState::ReadyForTranscription
        );
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[test]
    fn publication_error_leaves_the_incomplete_name() {
        let session_path = output_directory("publication-failure");
        let tracks = session_path.join(TRACK_DIRECTORY_NAME);
        fs::create_dir_all(&tracks).unwrap();
        let part_path = tracks.join("user-789.flac.part");
        fs::write(&part_path, b"finalised encoder bytes").unwrap();
        fs::write(tracks.join("user-789.flac"), b"existing").unwrap();

        let error = publish_track(&session_path, 789).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(part_path.is_file());
        fs::remove_dir_all(session_path).unwrap();
    }

    #[tokio::test]
    async fn active_recording_excludes_offline_mutation_until_finalisation() {
        let directory = output_directory("lease");
        let participants = ParticipantContext::empty_for_test();
        let (_sender, drain) = start(&directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        assert!(SessionOperationLease::acquire(&session_path).is_err());
        let error = crate::routine_recovery::run(&session_path, &[]).unwrap_err();
        assert!(error.to_string().contains("another mutating operation"));
        drain.stop().await.unwrap();
        assert!(SessionOperationLease::acquire(&session_path).is_ok());
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn actual_consumer_error_closes_ingress_without_operator_stop() {
        let output_directory = output_directory("consumer-closure");
        let participants = ParticipantContext::empty_for_test();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();

        sender.try_send_speaker_mapping(123, Some("not-a-user-id".to_owned()), 1);
        tokio::time::timeout(Duration::from_secs(5), sender.consumer_closed())
            .await
            .expect("consumer closure should wake recording orchestration");
        let error = drain.stop().await.unwrap_err();
        assert!(error.to_string().contains("invalid Discord user ID"));
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert_eq!(session.record().failures[0].kind, "capture_consumer");
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn consumer_failure_is_returned_and_cannot_leave_a_clean_session() {
        let session_path = output_directory("consumer-failure");
        fs::create_dir(&session_path).unwrap();
        let participants = ParticipantContext::empty_for_test();
        session::SessionStore::create(
            &session_path,
            NewSession {
                session_id: "session-consumer-failure",
                started_at_unix_millis: 1_000,
                configuration_version: 1,
                guild_id: "123",
                channel_id: "456",
                participants: &participants,
            },
        )
        .unwrap();
        let (stop, _stop_receiver) = oneshot::channel();
        let task = tokio::spawn(async {
            Err(io::Error::other(
                "injected authoritative journal write failure",
            ))
        });
        let drain = CaptureDrain {
            lease: Arc::new(SessionOperationLease::acquire(&session_path).unwrap()),
            stop,
            task,
            reconstruction: LiveReconstruction::start(&session_path, Default::default()),
            metrics: Arc::new(ProducerMetrics::default()),
            session_directory: session_path.clone(),
        };

        let error = drain.stop().await.unwrap_err();

        assert!(error.to_string().contains("authoritative journal"));
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert_eq!(session.record().failures[0].kind, "capture_consumer");
        fs::remove_dir_all(session_path).unwrap();
    }

    #[tokio::test]
    async fn finalisation_error_is_returned_and_marks_operator_action() {
        let output_directory = output_directory("finalisation-error");
        let participants = ParticipantContext::empty_for_test();
        let (_sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        fs::remove_file(session_path.join(PARTICIPANT_SNAPSHOT_FILE_NAME)).unwrap();

        let error = drain.stop().await.unwrap_err();

        assert!(error.to_string().contains("participant"));
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert_eq!(session.record().failures[0].kind, "recording_finalization");
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn external_gateway_failure_still_drains_and_finalises_capture() {
        let output_directory = output_directory("gateway-termination");
        let participants = ParticipantContext::empty_for_test();
        let (_sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();

        let outcome = drain
            .stop_after_failure(
                "gateway_terminated",
                "gateway stopped before Ctrl-C".to_owned(),
            )
            .await
            .unwrap();

        assert_eq!(
            outcome,
            RecordingOutcome::AwaitingOperator {
                incomplete_users: Vec::new()
            }
        );
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().failures[0].kind, "gateway_terminated");
        let manifest = TrackManifest::read(&session_path.join("tracks.json")).unwrap();
        assert!(manifest.tracks.is_empty());
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn authoritative_queue_drop_prevents_clean_recording_state() {
        let output_directory = output_directory("authoritative-drop");
        let participants = ParticipantContext::empty_for_test();
        let (_sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        drain.metrics.full_drops.fetch_add(1, Ordering::Relaxed);
        drain.metrics.packet_drops.fetch_add(1, Ordering::Relaxed);

        let outcome = drain.stop().await.unwrap();

        assert_eq!(
            outcome,
            RecordingOutcome::AwaitingOperator {
                incomplete_users: Vec::new()
            }
        );
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(
            session.record().failures[0].kind,
            "capture_authoritative_drop"
        );
        assert!(
            session.record().failures[0]
                .message
                .contains("1 packet, 0 event")
        );
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn playout_evidence_drop_does_not_affect_archived_audio_or_success() {
        let output_directory = output_directory("playout-drop");
        let participants = ParticipantContext::empty_for_test();
        let (sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        let frames = opus_frames(1);
        sender.try_send_speaker_mapping(123, Some("789".into()), 1);
        sender.try_send(opus_packet(123, 1, &frames[0]));
        drain.metrics.full_drops.fetch_add(1, Ordering::Relaxed);
        drain.metrics.playout_drops.fetch_add(1, Ordering::Relaxed);
        drain.metrics.audio_drops.fetch_add(1, Ordering::Relaxed);

        let outcome = drain.stop().await.unwrap();

        assert_eq!(outcome, RecordingOutcome::ReadyForTranscription);
        assert!(session_path.join("tracks/user-789.flac").is_file());
        let session = session::SessionStore::load(&session_path).unwrap();
        let failure = &session.record().failures[0];
        assert_eq!(failure.kind, "playout_evidence_drop");
        assert!(failure.message.contains("classification consistent: true"));
        fs::remove_dir_all(output_directory).unwrap();
    }

    #[tokio::test]
    async fn ready_transition_persistence_failure_cannot_strand_recorded_clean() {
        let output_directory = output_directory("ready-transition-failure");
        let participants = ParticipantContext::empty_for_test();
        let (_sender, drain) =
            start(&output_directory, "123", "456", 1, &participants, false).unwrap();
        let session_path = drain.session_directory().to_path_buf();
        // Finalisation writes its checkpoint, then recorded_clean, then the
        // ready state. Fail only that third metadata publication.
        session::fail_record_write_after(&session_path, 2);

        let error = drain.stop().await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("injected one-shot session record persistence failure")
        );
        let session = session::SessionStore::load(&session_path).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        let failure = session
            .record()
            .failures
            .iter()
            .find(|failure| failure.kind == "recording_finalization")
            .expect("finalisation failure should be durable");
        assert_eq!(failure.state, WorkflowState::RecordedClean);
        fs::remove_dir_all(output_directory).unwrap();
    }
}
