//! Incremental routine FLAC creation from the durable packet journal.
//!
//! The authoritative capture consumer never hands audio to this stage. It
//! writes the packet and event journals; this stage follows those files on a
//! dedicated thread and runs the shared packet reconstruction over them. The
//! journal is therefore the queue between producer and consumer: the stage may
//! fall behind under load, read in batches and catch up later, but it cannot
//! cause accepted recording data to be dropped, and it never blocks capture.
//!
//! When capture has stopped, drained and synchronised the journals, the stage
//! reads them to the end, finalises every user track and reports.

use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};

use crate::{
    artifacts::{EVENT_JOURNAL_FILE_NAME, PACKET_JOURNAL_FILE_NAME, TRACK_DIRECTORY_NAME},
    reconstruction::{
        ArrivalClock, JournalCursor, ReconstructionOutcome, ReconstructionSettings, Reconstructor,
        flac_sinks,
    },
};

const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Handle owned by capture for the background reconstruction thread.
pub(crate) struct LiveReconstruction {
    journals_complete: Arc<AtomicBool>,
    thread: JoinHandle<LiveReport>,
}

/// Outcome and throughput evidence returned at shutdown.
pub(crate) struct LiveReport {
    pub(crate) result: Result<ReconstructionOutcome, String>,
    pub(crate) packets: u64,
    pub(crate) packet_bytes: u64,
    /// Largest observed distance between journal size and consumed bytes.
    pub(crate) max_backlog_bytes: u64,
    /// Time from the journals being declared complete to final output.
    pub(crate) drain: Duration,
}

impl LiveReconstruction {
    /// Start after the session journals exist with complete headers.
    pub(crate) fn start(session_directory: &Path, known_participants: HashSet<u64>) -> Self {
        let journals_complete = Arc::new(AtomicBool::new(false));
        let complete = Arc::clone(&journals_complete);
        let directory = session_directory.to_path_buf();
        let thread = thread::Builder::new()
            .name("echoscribe-reconstruction".to_owned())
            .spawn(move || run(&directory, &complete, &known_participants))
            .expect("failed to spawn the live reconstruction thread");
        Self {
            journals_complete,
            thread,
        }
    }

    /// Declare the journals complete and wait for the remaining work. Call
    /// only after the capture consumer has flushed and synchronised them.
    pub(crate) async fn finish(self) -> LiveReport {
        let drain_started = Instant::now();
        self.journals_complete.store(true, Ordering::Release);
        let thread = self.thread;
        match tokio::task::spawn_blocking(move || thread.join()).await {
            Ok(Ok(mut report)) => {
                report.drain = drain_started.elapsed();
                report
            }
            Ok(Err(_)) => failed_report("live reconstruction thread panicked"),
            Err(error) => failed_report(&format!("live reconstruction join failed: {error}")),
        }
    }
}

fn failed_report(message: &str) -> LiveReport {
    LiveReport {
        result: Err(message.to_owned()),
        packets: 0,
        packet_bytes: 0,
        max_backlog_bytes: 0,
        drain: Duration::ZERO,
    }
}

fn run(directory: &Path, journals_complete: &AtomicBool, known: &HashSet<u64>) -> LiveReport {
    let packets_path = directory.join(PACKET_JOURNAL_FILE_NAME);
    let mut report = failed_report("");
    let result = (|| -> Result<ReconstructionOutcome> {
        let mut cursor =
            JournalCursor::open(&packets_path, &directory.join(EVENT_JOURNAL_FILE_NAME))?;
        let tracks = directory.join(TRACK_DIRECTORY_NAME);
        let mut engine = Reconstructor::new(
            ReconstructionSettings {
                clock: ArrivalClock::UNITY,
                packet_journal_format: cursor.packet_format(),
            },
            Some(flac_sinks(move |user| Some(live_track_path(&tracks, user)))),
        );
        let mut warned = HashSet::new();
        loop {
            // Read the flag before reading data: once set, everything the
            // capture consumer accepted is already flushed and synchronised.
            let complete = journals_complete.load(Ordering::Acquire);
            let journal_length = fs::metadata(&packets_path)
                .context("failed to inspect packet journal")?
                .len();
            report.max_backlog_bytes = report
                .max_backlog_bytes
                .max(journal_length.saturating_sub(cursor.packet_offset()));
            let (fed, finished) = cursor.pump(&mut engine, complete)?;
            report.packets += fed;
            for user in engine.observed_users().collect::<Vec<_>>() {
                if !known.contains(&user) && warned.insert(user) {
                    eprintln!(
                        "Discord user {user} is missing from participant context; \
                         recording continues with default participant metadata."
                    );
                }
            }
            if finished {
                report.packet_bytes = cursor.packet_offset();
                break;
            }
            if fed == 0 {
                thread::sleep(POLL_INTERVAL);
            }
        }
        let outcome = crate::reconstruction::finish_from_journals(
            engine,
            &packets_path,
            &directory.join(EVENT_JOURNAL_FILE_NAME),
            None,
        )?;
        for track in &outcome.tracks {
            if track.reconstruction.complete_ordering && track.written {
                crate::verify_tracks::verify_track_file(
                    &live_track_path(&directory.join(TRACK_DIRECTORY_NAME), track.discord_user_id),
                    track.length_samples,
                )?;
            }
        }
        Ok(outcome)
    })();
    report.result = result.map_err(|error| format!("{error:#}"));
    report
}

pub(crate) fn live_track_path(track_directory: &Path, discord_user_id: u64) -> PathBuf {
    track_directory.join(format!("user-{discord_user_id}.flac.part"))
}

#[cfg(test)]
mod tests {
    use std::{
        env,
        fs::OpenOptions,
        io::Write,
        process,
        time::{SystemTime, UNIX_EPOCH},
    };

    use flac_codec::decode::FlacSampleReader;

    use super::*;
    use crate::{
        journal,
        reconstruction::{
            reconstruct_session,
            tests::{memory_sinks, opus_frames, packet},
        },
        session::{SessionEvent, write_event},
    };

    fn test_directory(label: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "echoscribe-live-reconstruction-{label}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(directory.join(TRACK_DIRECTORY_NAME)).unwrap();
        directory
    }

    /// Two users, a reconnect, delayed identity, reordering and a gap.
    fn journal_content() -> (Vec<SessionEvent>, Vec<journal::PacketRecord>) {
        let frames = opus_frames(12);
        let events = vec![
            SessionEvent::speaker_mapping(1, 100, Some("11".into()), 1),
            SessionEvent::speaker_mapping(2, 200, Some("22".into()), 1),
            SessionEvent::user_disconnected(400_000_000, "11".into()),
            SessionEvent::speaker_mapping(700_000_000, 300, Some("11".into()), 1),
        ];
        let packets = vec![
            packet(100, 1, 0, 100, &frames[0], Some(2)),
            packet(200, 7, 5_000, 110, &frames[1], Some(2)),
            packet(100, 3, 1_920, 140, &frames[2], Some(2)),
            packet(100, 2, 960, 150, &frames[3], Some(2)),
            packet(200, 8, 5_960, 130, &frames[4], Some(2)),
            packet(300, 40, 0, 600, &frames[5], Some(3)),
            packet(300, 41, 960, 620, &frames[6], Some(3)),
            packet(300, 42, 1_920, 900, &frames[7], Some(4)),
            packet(200, 12, 9_800, 2_000, &frames[8], Some(4)),
        ];
        (events, packets)
    }

    fn write_journals(
        directory: &Path,
        events: &[SessionEvent],
        packets: &[journal::PacketRecord],
    ) {
        let mut bytes = Vec::new();
        journal::write_file_header(&mut bytes).unwrap();
        for record in packets {
            journal::write_record(&mut bytes, record).unwrap();
        }
        fs::write(directory.join(PACKET_JOURNAL_FILE_NAME), bytes).unwrap();
        let mut bytes = Vec::new();
        for event in events {
            write_event(&mut bytes, event).unwrap();
        }
        fs::write(directory.join(EVENT_JOURNAL_FILE_NAME), bytes).unwrap();
    }

    fn read_flac(path: &Path) -> Vec<i32> {
        let mut reader = FlacSampleReader::open(path).unwrap();
        let mut samples = Vec::new();
        reader.read_to_end(&mut samples).unwrap();
        samples
    }

    #[tokio::test]
    async fn incremental_tracks_match_offline_replay_while_following_growing_journals() {
        let directory = test_directory("growing");
        let (events, packets) = journal_content();
        let packets_path = directory.join(PACKET_JOURNAL_FILE_NAME);
        let events_path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut header = Vec::new();
        journal::write_file_header(&mut header).unwrap();
        fs::write(&packets_path, header).unwrap();
        fs::write(&events_path, b"").unwrap();

        let stage = LiveReconstruction::start(&directory, HashSet::from([11, 22]));
        let mut packet_file = OpenOptions::new().append(true).open(&packets_path).unwrap();
        let mut event_file = OpenOptions::new().append(true).open(&events_path).unwrap();
        let mut events_written = 0;
        for record in &packets {
            // Publish events lazily and split records across writes, as a
            // buffered writer may, so the stage must wait for complete data.
            while events_written < record.event_position.unwrap() as usize {
                let mut line = Vec::new();
                write_event(&mut line, &events[events_written]).unwrap();
                let (first, rest) = line.split_at(line.len() / 2);
                event_file.write_all(first).unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
                event_file.write_all(rest).unwrap();
                events_written += 1;
            }
            let mut bytes = Vec::new();
            journal::write_record(&mut bytes, record).unwrap();
            let (first, rest) = bytes.split_at(7);
            packet_file.write_all(first).unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            packet_file.write_all(rest).unwrap();
        }
        for event in &events[events_written..] {
            write_event(&mut event_file, event).unwrap();
        }
        packet_file.sync_all().unwrap();
        event_file.sync_all().unwrap();
        let report = stage.finish().await;
        let live = report.result.unwrap();
        assert!(report.max_backlog_bytes > 0);
        assert_eq!(report.packets, packets.len() as u64);

        let (sinks, offline_pcm) = memory_sinks();
        let session = crate::session::SessionFiles {
            journal_cutoff: None,
            packets: crate::session::FileDescription {
                path: PACKET_JOURNAL_FILE_NAME.into(),
                format: journal::FORMAT_VERSION,
            },
            playout: crate::session::FileDescription {
                path: "playout.dat".into(),
                format: crate::playout::FORMAT_VERSION,
            },
            events: crate::session::FileDescription {
                path: EVENT_JOURNAL_FILE_NAME.into(),
                format: crate::session::EVENT_FORMAT_VERSION,
            },
            participants: crate::session::FileDescription {
                path: "participants.toml".into(),
                format: 2,
            },
            tracks: crate::session::FileDescription {
                path: "tracks.json".into(),
                format: 3,
            },
            work_items: None,
            results: None,
            transcript: None,
        };
        let offline = reconstruct_session(
            &directory,
            &session,
            Reconstructor::new(
                ReconstructionSettings {
                    clock: ArrivalClock::UNITY,
                    packet_journal_format: journal::FORMAT_VERSION,
                },
                Some(sinks),
            ),
        )
        .unwrap();

        assert_eq!(live.provenance, offline.provenance);
        assert_eq!(live.tracks.len(), 2);
        for (live_track, offline_track) in live.tracks.iter().zip(&offline.tracks) {
            assert!(live_track.written);
            assert_eq!(live_track.reconstruction, offline_track.reconstruction);
            assert_eq!(live_track.length_samples, offline_track.length_samples);
            let user = live_track.discord_user_id;
            let flac = read_flac(&live_track_path(
                &directory.join(TRACK_DIRECTORY_NAME),
                user,
            ));
            let offline_samples = offline_pcm.lock().unwrap()[&user].0.lock().unwrap().clone();
            assert_eq!(
                flac,
                offline_samples
                    .iter()
                    .map(|s| i32::from(*s))
                    .collect::<Vec<_>>()
            );
        }
        // User 11 spans both SSRCs, including audio journalled before its
        // replacement SSRC was mapped.
        assert_eq!(live.tracks[0].source_ssrcs, [100, 300]);
        fs::remove_dir_all(directory).unwrap();
    }

    // The expected PCM is decoded directly in sender order, independently of the scheduler.
    fn sender_pcm(frames: &[Vec<u8>]) -> Vec<i32> {
        let mut decoder = opus2::Decoder::new(48000, opus2::Channels::Mono).unwrap();
        let mut out = Vec::new();
        for frame in frames {
            let mut pcm = [0; 5760];
            let n = decoder.decode(frame, &mut pcm, false).unwrap();
            out.extend(pcm[..n].iter().map(|s| i32::from(*s)));
        }
        out
    }

    #[tokio::test]
    async fn exceptional_late_run_head_is_replayed_before_publication() {
        let dir = test_directory("complete-order");
        let frames = opus_frames(5);
        let events = vec![
            SessionEvent::speaker_mapping(0, 100, Some("11".into()), 1),
            SessionEvent::speaker_mapping(0, 200, Some("22".into()), 1),
        ];
        // Sequence 1 is absent. Sequence 2 arrives after 3 has been committed.
        let packets = vec![
            packet(100, 3, 1920, 140, &frames[1], Some(2)),
            packet(200, 10, 0, 150, &frames[0], Some(2)),
            packet(100, 4, 2880, 160, &frames[2], Some(2)),
            packet(100, 5, 3840, 1200, &frames[3], Some(2)),
            packet(100, 2, 960, 1300, &frames[0], Some(2)),
            packet(100, 6, 4800, 1320, &frames[4], Some(2)),
        ];
        write_journals(&dir, &events, &packets);
        let outcome = LiveReconstruction::start(&dir, HashSet::new())
            .finish()
            .await
            .result
            .unwrap();
        let track = &outcome.tracks[0];
        assert!(
            track.reconstruction.complete_ordering && track.written,
            "complete={}, written={}, failure={:?}",
            track.reconstruction.complete_ordering,
            track.written,
            track.failure
        );
        assert_eq!(track.reconstruction.segments, [[5760, 10560]]);
        let unaffected = &outcome.tracks[1];
        assert!(!unaffected.reconstruction.complete_ordering && unaffected.written);
        assert_eq!(unaffected.reconstruction.segments, [[7200, 8160]]);
        assert_eq!(
            read_flac(&dir.join("tracks/user-22.flac.part"))[7200..],
            sender_pcm(&frames[..1])
        );
        assert_eq!(track.reconstruction.late_packets, 1);
        assert_eq!(
            read_flac(&dir.join("tracks/user-11.flac.part"))[5760..],
            sender_pcm(&frames)
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_late_gap_fill_can_change_an_already_written_run_anchor() {
        let dir = test_directory("late-gap-anchor");
        let frames = opus_frames(4);
        let events = vec![
            SessionEvent::speaker_mapping(0, 100, Some("11".into()), 1),
            SessionEvent::speaker_mapping(0, 200, Some("22".into()), 1),
        ];
        // 4 beat the head to capture. At release time sequence 2 is still
        // missing, so 4's arrival cannot yet be projected back to the head.
        let packets = vec![
            packet(100, 4, 2880, 100, &frames[3], Some(2)),
            packet(100, 1, 0, 1200, &frames[0], Some(2)),
            packet(100, 3, 1920, 2100, &frames[2], Some(2)),
            packet(200, 1, 0, 2220, &frames[0], Some(2)),
            packet(100, 2, 960, 2300, &frames[1], Some(2)),
        ];
        write_journals(&dir, &events, &packets);
        let outcome = LiveReconstruction::start(&dir, HashSet::new())
            .finish()
            .await
            .result
            .unwrap();
        let track = &outcome.tracks[0];
        assert_eq!(track.reconstruction.segments, [[1920, 5760]]);
        assert_eq!(
            read_flac(&dir.join("tracks/user-11.flac.part"))[1920..],
            sender_pcm(&frames)
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn regressing_packet_event_position_cannot_reuse_a_later_owner() {
        let dir = test_directory("event-position-regression");
        let frames = opus_frames(2);
        let events = vec![
            SessionEvent::speaker_mapping(0, 100, Some("11".into()), 1),
            SessionEvent::speaker_mapping(1, 100, Some("22".into()), 1),
        ];
        let packets = vec![
            packet(100, 1, 0, 10, &frames[0], Some(2)),
            packet(100, 2, 960, 30, &frames[1], Some(1)),
        ];
        write_journals(&dir, &events, &packets);
        let report = LiveReconstruction::start(&dir, HashSet::new())
            .finish()
            .await;
        assert!(
            report
                .result
                .err()
                .unwrap()
                .contains("event position regressed")
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn retiring_transport_tail_precedes_reconnect_audio() {
        let dir = test_directory("retiring-tail");
        let old = opus_frames(3);
        let new = opus_frames(2);
        let events = vec![
            SessionEvent::speaker_mapping(0, 100, Some("11".into()), 1),
            SessionEvent::user_disconnected(80_000_000, "11".into()),
            SessionEvent::speaker_mapping(85_000_000, 200, Some("11".into()), 1),
        ];
        let packets = vec![
            packet(100, 1, 0, 0, &old[0], Some(1)),
            packet(100, 3, 1920, 40, &old[1], Some(1)),
            packet(200, 1, 0, 90, &new[0], Some(3)),
            packet(100, 4, 2880, 110, &old[2], Some(3)),
            packet(200, 2, 960, 1110, &new[1], Some(3)),
        ];
        write_journals(&dir, &events, &packets);
        let outcome = LiveReconstruction::start(&dir, HashSet::new())
            .finish()
            .await
            .result
            .unwrap();
        let track = &outcome.tracks[0];
        assert_eq!(
            track.reconstruction.segments,
            [[0, 960], [1920, 3840], [4320, 6240]]
        );
        let pcm = read_flac(&dir.join("tracks/user-11.flac.part"));
        let expected = sender_pcm(&old);
        assert_eq!(pcm[..960], expected[..960]);
        assert_eq!(pcm[1920..3840], expected[960..]);
        assert_eq!(pcm[4320..], sender_pcm(&new));
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn backlog_is_drained_completely_at_shutdown() {
        let directory = test_directory("backlog");
        let (events, packets) = journal_content();
        // The whole session is already journalled before the stage starts:
        // the consumer is maximally behind capture.
        write_journals(&directory, &events, &packets);

        let report = LiveReconstruction::start(&directory, HashSet::from([11, 22]))
            .finish()
            .await;

        let outcome = report.result.unwrap();
        assert!(report.max_backlog_bytes > 0);
        assert_eq!(report.packets, packets.len() as u64);
        assert_eq!(
            outcome
                .tracks
                .iter()
                .map(|track| track.reconstruction.packets)
                .sum::<u64>(),
            packets.len() as u64
        );
        assert!(outcome.unattributed.is_empty());
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn truncated_journal_at_shutdown_is_an_explicit_failure() {
        let directory = test_directory("truncated");
        let (events, packets) = journal_content();
        write_journals(&directory, &events, &packets);
        let path = directory.join(PACKET_JOURNAL_FILE_NAME);
        let length = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(length - 3)
            .unwrap();

        let report = LiveReconstruction::start(&directory, HashSet::new())
            .finish()
            .await;

        let Err(error) = report.result else {
            panic!("a truncated journal must fail reconstruction");
        };
        assert!(error.contains("truncated"));
        fs::remove_dir_all(directory).unwrap();
    }
}
