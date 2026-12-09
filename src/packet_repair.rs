//! Operator-controlled rebuild of every routine track of a stopped session
//! from its packet journal.
//!
//! This replaces derived audio produced by the historical playout path (or
//! re-runs packet reconstruction) without touching recording evidence: the
//! packet, playout and event journals, participant snapshot, recording times
//! and failure/checkpoint history are preserved.
//!
//! Publication order is chosen so an interruption can never leave stale
//! transcription authority describing new audio:
//!
//! 1. reconstruct into a staging directory and fully verify every track;
//! 2. withdraw work/result/transcript authority (`awaiting_operator`);
//! 3. move the stale transcription files aside, still readable;
//! 4. replace the tracks and publish the matching manifest;
//! 5. return the session to `ready_for_transcription`.
//!
//! An interrupted run is completed by running the same command again.

use std::{
    collections::HashSet,
    fs::{self, File},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, anyhow, bail};

use crate::{
    artifacts::{
        PARTIAL_TRANSCRIPT_FILE_NAME, TRACK_DIRECTORY_NAME, TRANSCRIPTION_DIRECTORY_NAME,
        TRANSCRIPTION_RESULTS_FILE_NAME, WORK_ITEM_MANIFEST_FILE_NAME,
    },
    continuation::is_authoritative_recording_fault,
    journal,
    operation_lease::SessionOperationLease,
    participants::ParticipantContext,
    reconstruction::{
        ArrivalClock, ReconstructionSettings, Reconstructor, describe_track, flac_sinks,
        measure_arrival_clock, reconstruct_session,
    },
    session::{SessionStore, WorkflowState},
    track_manifest::TrackManifest,
    verify_tracks,
};

const STAGING_DIRECTORY_NAME: &str = ".packet-reconstruction";
const SUPERSEDED_DIRECTORY_NAME: &str = "superseded";
const FINAL_TRANSCRIPT_FILE_NAME: &str = "transcript.txt";

pub(crate) fn run(session_directory: &Path, clock: Option<ArrivalClock>) -> Result<()> {
    let session_directory = fs::canonicalize(session_directory).with_context(|| {
        format!(
            "failed to resolve session directory {}",
            session_directory.display()
        )
    })?;
    let _lease = SessionOperationLease::acquire(&session_directory)?;
    let mut session = SessionStore::load(&session_directory).with_context(|| {
        format!(
            "failed to load workflow state from {}",
            session_directory.display()
        )
    })?;
    let record = session.record().clone();

    // Refusals: nothing has been changed yet.
    if record.state == WorkflowState::Recording {
        bail!("reconstruct requires a stopped recording; run recover for an interrupted recording");
    }
    if record.files.packets.format == journal::FORMAT_VERSION
        && record.files.journal_cutoff.is_none()
        && record
            .failures
            .iter()
            .any(|f| f.kind == "recording_interrupted")
    {
        bail!("run recover first to establish the interrupted recording journal cutoff");
    }
    if let Some(failure) = record
        .failures
        .iter()
        .find(|failure| is_authoritative_recording_fault(failure, record.files.playout.format))
    {
        bail!(
            "authoritative recording evidence is incomplete ({}): {}",
            failure.kind,
            failure.message
        );
    }
    let clock = match clock {
        Some(clock) => clock,
        None if record.files.packets.format == journal::LEGACY_FORMAT_VERSION => bail!(
            "historical format-1 packet journals require an explicit arrival clock scale, \
             justified by the recording's own evidence (see the measurement below)\n{}",
            describe_clock_evidence(&session_directory, &record)?
        ),
        None => ArrivalClock::UNITY,
    };
    let participants =
        ParticipantContext::load(&session_directory.join(&record.files.participants.path))?;
    if participants.format_version() != record.files.participants.format {
        bail!("participant snapshot format does not match session.json");
    }
    println!("{}", describe_clock_evidence(&session_directory, &record)?);
    println!(
        "Reconstructing every routine track with arrival clock scale {}/{}.",
        clock.numerator(),
        clock.denominator()
    );

    // A complete-record EOF alone cannot detect loss of a journal suffix.
    // On retry, tracks.json may already be replaced while session.json still
    // names the old manifest format.
    let mut previous_records = None;
    if record.files.tracks.format == crate::artifacts::PACKET_TRACK_MANIFEST_FORMAT_VERSION
        || record.packet_reconstruction_pending()
    {
        match TrackManifest::read(&session_directory.join(&record.files.tracks.path)) {
            Ok(prior) => previous_records = prior.reconstruction.map(|p| p.packet_records),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }

    // 1. Stage and verify.
    let track_directory = session_directory.join(TRACK_DIRECTORY_NAME);
    let staging = track_directory.join(STAGING_DIRECTORY_NAME);
    if staging.exists() {
        // Only this command creates it and it is never authoritative.
        println!("Removing stale staging output {}.", staging.display());
        fs::remove_dir_all(&staging)
            .with_context(|| format!("failed to remove {}", staging.display()))?;
    }
    fs::create_dir_all(&staging)?;
    let manifest = match stage_tracks(&session_directory, &record, clock, &participants, &staging) {
        Ok(manifest) => manifest,
        Err(error) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(error.context("no session artefact was changed"));
        }
    };
    if previous_records
        .is_some_and(|n| manifest.reconstruction.as_ref().unwrap().packet_records < n)
    {
        fs::remove_dir_all(&staging)?;
        bail!("packet journal contains fewer records than the published reconstruction");
    }
    let staged = |user: u64| staging.join(format!("user-{user}.flac"));

    // 2. Withdraw transcription authority before any derived file changes.
    let started_at = unix_millis_now()?;
    session
        .begin_packet_reconstruction(started_at)
        .context("failed to withdraw stale transcription authority")?;

    // 3-5. Replace derived artefacts and publish.
    let superseded = supersede_transcription(&session_directory, started_at)?;
    let new_users = manifest
        .tracks
        .iter()
        .map(|track| track.user_id())
        .collect::<HashSet<_>>();
    for track in &manifest.tracks {
        let user = track.user_id();
        if track.state == crate::track_manifest::TrackState::NoDecodableAudio {
            crate::reconstruction::remove_no_audio_files(&track_directory, user)?;
            continue;
        }
        let final_path = track_directory.join(format!("user-{user}.flac"));
        fs::rename(staged(user), &final_path).with_context(|| {
            format!(
                "failed to publish reconstructed track {}",
                final_path.display()
            )
        })?;
        let part_path = track_directory.join(format!("user-{user}.flac.part"));
        if part_path.exists() {
            fs::remove_file(&part_path)?;
        }
    }
    File::open(&track_directory)?.sync_all()?;
    manifest.write(&session_directory)?;
    session
        .publish_packet_reconstruction(unix_millis_now()?)
        .context("reconstructed tracks are published, but session.json could not declare them; run reconstruct again")?;
    fs::remove_dir_all(&staging)?;

    report_orphan_tracks(&track_directory, &new_users)?;
    if let Some(directory) = superseded {
        println!(
            "Previous transcription files were moved to {}; they no longer describe the audio.",
            directory.display()
        );
    }
    println!(
        "Session {} is ready for transcription with {} packet-reconstructed track(s). \
         Run: echoscribe continue {} <config>",
        record.session_id,
        manifest.tracks.len(),
        session_directory.display()
    );
    Ok(())
}

/// Reconstruct every user into `staging` and fully verify each file.
fn stage_tracks(
    session_directory: &Path,
    record: &crate::session::SessionRecord,
    clock: ArrivalClock,
    participants: &ParticipantContext,
    staging: &Path,
) -> Result<TrackManifest> {
    let staged = |user: u64| staging.join(format!("user-{user}.flac"));
    let sink_directory = staging.to_path_buf();
    let outcome = reconstruct_session(
        session_directory,
        &record.files,
        Reconstructor::new(
            ReconstructionSettings {
                clock,
                packet_journal_format: record.files.packets.format,
            },
            Some(flac_sinks(move |user| {
                Some(sink_directory.join(format!("user-{user}.flac")))
            })),
        ),
    )
    .context("packet reconstruction failed")?;
    if let Some(unattributed) = outcome.unattributed_description() {
        bail!("packets have no positive Discord user attribution: {unattributed}");
    }
    let mut descriptions = Vec::new();
    for track in &outcome.tracks {
        let user = track.discord_user_id;
        if let Some(failure) = &track.failure {
            bail!("Discord user {user}: {failure}");
        }
        if track.no_decodable_audio() {
            descriptions.push(describe_track(track, participants, None));
            continue;
        }
        if !track.written {
            bail!("Discord user {user}: no track was written");
        }
        verify_tracks::verify_track_file(&staged(user), track.length_samples)?;
        let stats = &track.reconstruction;
        println!(
            "Staged and verified Discord user {user} ({}): {} packets decoded, {} invalid, \
             {} late, {} runs ({} delayed by {} samples), {} samples, SSRCs {:?}.",
            track.display_name,
            stats.decoded_packets,
            stats.invalid_packets,
            stats.late_packets,
            stats.segments.len(),
            stats.delayed_runs,
            stats.delayed_samples,
            track.length_samples,
            track.source_ssrcs,
        );
        descriptions.push(describe_track(track, participants, None));
    }
    let manifest = TrackManifest::new_packet_reconstructed(
        record.session_id.clone(),
        outcome.provenance,
        descriptions,
    );
    manifest.validate()?;
    let provenance = manifest
        .reconstruction
        .as_ref()
        .expect("packet manifest has provenance");
    println!(
        "Accounted for {} packet records: {} attributed, {} exact duplicates.",
        provenance.packet_records,
        provenance
            .ssrcs
            .iter()
            .map(|ssrc| ssrc.packets)
            .sum::<u64>(),
        provenance.duplicate_packets
    );
    Ok(manifest)
}

fn describe_clock_evidence(
    session_directory: &Path,
    record: &crate::session::SessionRecord,
) -> Result<String> {
    let evidence = measure_arrival_clock(
        &session_directory.join(&record.files.packets.path),
        record.files.journal_cutoff,
    )?;
    let mut text = format!(
        "Arrival-clock evidence: {} contiguous 50-packet windows",
        evidence.windows
    );
    if let Some(median) = evidence.median_arrival_ms_per_20ms {
        text.push_str(&format!(
            ", median {median:.4} ms of arrival per 20 ms of media (implied scale {:.5})",
            20.0 / median
        ));
    }
    if let Some(stopped) = record.stopped_at_unix_millis {
        let wall_seconds = stopped.saturating_sub(record.started_at_unix_millis) as f64 / 1e3;
        let last_arrival = evidence.last_arrival_nanos as f64 / 1e9;
        if last_arrival > 0.0 {
            text.push_str(&format!(
                "; recorded wall duration {wall_seconds:.3}s against last packet arrival \
                 {last_arrival:.3}s (ratio {:.5})",
                wall_seconds / last_arrival
            ));
        }
    }
    text.push('.');
    Ok(text)
}

/// Move fixed-path transcription authority aside so a later transcription
/// cannot overwrite it and nothing at those paths describes the old audio.
fn supersede_transcription(
    session_directory: &Path,
    at_unix_millis: u64,
) -> Result<Option<PathBuf>> {
    let transcription = session_directory.join(TRANSCRIPTION_DIRECTORY_NAME);
    let candidates = [
        transcription.join(WORK_ITEM_MANIFEST_FILE_NAME),
        transcription.join(TRANSCRIPTION_RESULTS_FILE_NAME),
        transcription.join(FINAL_TRANSCRIPT_FILE_NAME),
        session_directory.join(PARTIAL_TRANSCRIPT_FILE_NAME),
    ];
    let present = candidates
        .into_iter()
        .filter(|path| path.is_file())
        .collect::<Vec<_>>();
    if present.is_empty() {
        return Ok(None);
    }
    let root = transcription.join(SUPERSEDED_DIRECTORY_NAME);
    fs::create_dir_all(&root)?;
    let mut destination = root.join(at_unix_millis.to_string());
    for suffix in 1.. {
        match fs::create_dir(&destination) {
            Ok(()) => break,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                destination = root.join(format!("{at_unix_millis}-{suffix}"));
            }
            Err(error) => {
                return Err(error).with_context(|| format!("create {}", destination.display()));
            }
        }
    }
    for path in present {
        let name = path
            .file_name()
            .ok_or_else(|| anyhow!("transcription path has no file name"))?;
        fs::rename(&path, destination.join(name))
            .with_context(|| format!("failed to move {} aside", path.display()))?;
    }
    for directory in [
        destination.as_path(),
        destination.parent().expect("superseded root"),
        transcription.as_path(),
        session_directory,
    ] {
        File::open(directory)?.sync_all()?;
    }
    Ok(Some(destination))
}

fn report_orphan_tracks(track_directory: &Path, users: &HashSet<u64>) -> Result<()> {
    for entry in fs::read_dir(track_directory)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        let user = name
            .strip_prefix("user-")
            .and_then(|rest| rest.split('.').next())
            .and_then(|id| id.parse::<u64>().ok());
        if user.is_some_and(|user| !users.contains(&user)) {
            eprintln!(
                "Warning: {} has no attributable packets and is not described by tracks.json.",
                track_directory.join(name).display()
            );
        }
    }
    Ok(())
}

fn unix_millis_now() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock precedes Unix epoch")?
            .as_millis(),
    )
    .map_err(|_| anyhow!("current Unix timestamp does not fit in u64"))?)
}

#[cfg(test)]
mod tests {
    use std::{env, process};

    use super::*;
    use crate::{
        artifacts::{
            EVENT_JOURNAL_FILE_NAME, PACKET_JOURNAL_FILE_NAME, PLAYOUT_JOURNAL_FILE_NAME,
            WORK_ITEM_MANIFEST_PATH,
        },
        playout::{self, PlayoutDecision, PlayoutRecord},
        reconstruction::tests::{opus_frames, packet},
        session::{
            CheckpointRecord, FailureRecord, FileDescription, NewSession, SESSION_FORMAT_VERSION,
            SessionEvent, write_event,
        },
        track_manifest::{TrackDescription, TrackState},
    };

    /// A completed historical session: format-1 packets, playout-derived
    /// tracks, and published transcription authority. Playout selected only
    /// the first of user 11's six captured packets.
    fn historical_complete_session(label: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "echoscribe-packet-repair-{label}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(directory.join("tracks")).unwrap();
        fs::create_dir_all(directory.join("transcription")).unwrap();
        let directory = fs::canonicalize(directory).unwrap();
        let source = directory.join("source-participants.toml");
        fs::write(
            &source,
            "version = 2\n[participants.\"11\"]\nname = \"Eleven\"\nrole = \"gm\"\n\
             [participants.\"22\"]\ntranscribe = false\n",
        )
        .unwrap();
        let participants = ParticipantContext::load(&source).unwrap();
        SessionStore::create(
            &directory,
            NewSession {
                session_id: "session-historical",
                started_at_unix_millis: 1_000,
                configuration_version: 2,
                guild_id: "123",
                channel_id: "456",
                participants: &participants,
            },
        )
        .unwrap();
        crate::session::make_legacy_recording_for_test(&directory);

        let frames = opus_frames(8);
        let mut bytes = Vec::new();
        journal::write_legacy_file_header(&mut bytes).unwrap();
        // The historical arrival clock ran at 0.9x: 18 ms per 20 ms packet.
        for index in 0..6 {
            let record = packet(
                100,
                1 + index as u16,
                960 * index as u32,
                900 + 18 * index as u64,
                &frames[index],
                None,
            );
            journal::write_legacy_record(&mut bytes, &record).unwrap();
        }
        for index in 0..2 {
            let record = packet(
                200,
                50 + index,
                960 * u32::from(index),
                2_700,
                &frames[6],
                None,
            );
            journal::write_legacy_record(&mut bytes, &record).unwrap();
        }
        fs::write(directory.join(PACKET_JOURNAL_FILE_NAME), bytes).unwrap();
        let mut events = Vec::new();
        for event in [
            SessionEvent::user_identity(
                1,
                "11".into(),
                Some("Server Eleven".into()),
                None,
                "e".into(),
            ),
            SessionEvent::speaker_mapping(2, 100, Some("11".into()), 1),
            SessionEvent::speaker_mapping(3, 200, Some("22".into()), 1),
        ] {
            write_event(&mut events, &event).unwrap();
        }
        fs::write(directory.join(EVENT_JOURNAL_FILE_NAME), events).unwrap();
        let mut playout_bytes = Vec::new();
        playout::write_file_header(&mut playout_bytes).unwrap();
        playout::write_record(
            &mut playout_bytes,
            &PlayoutRecord {
                tick: 45,
                ssrc: 100,
                decision: PlayoutDecision::Packet {
                    sequence: 1,
                    timestamp: 0,
                    opus_payload: None,
                },
                decoded_samples: 960,
                routing: Some(playout::RoutingStamp {
                    elapsed_nanos: 900_000_000,
                    event_position: 3,
                }),
            },
        )
        .unwrap();
        fs::write(directory.join(PLAYOUT_JOURNAL_FILE_NAME), playout_bytes).unwrap();

        // Faulty playout-derived products and their transcription.
        for user in [11_u64, 22] {
            fs::write(
                directory.join(format!("tracks/user-{user}.flac")),
                b"old playout-derived audio",
            )
            .unwrap();
        }
        TrackManifest::new_with_format(
            2,
            "session-historical".into(),
            [11_u64, 22]
                .into_iter()
                .map(|user| {
                    TrackDescription::new(
                        user,
                        user.to_string(),
                        "participant".into(),
                        None,
                        format!("tracks/user-{user}.flac"),
                        TrackState::Complete,
                        960,
                        vec![if user == 11 { 100 } else { 200 }],
                        None,
                    )
                })
                .collect(),
        )
        .write(&directory)
        .unwrap();
        for name in ["work-items.jsonl", "results.jsonl", "transcript.txt"] {
            fs::write(directory.join("transcription").join(name), b"stale\n").unwrap();
        }
        let mut record = SessionStore::load(&directory).unwrap().record().clone();
        record.format = SESSION_FORMAT_VERSION;
        record.state = WorkflowState::Complete;
        record.stopped_at_unix_millis = Some(12_000);
        record.files.work_items = Some(FileDescription {
            path: WORK_ITEM_MANIFEST_PATH.into(),
            format: 2,
        });
        record.files.results = Some(FileDescription {
            path: "transcription/results.jsonl".into(),
            format: 2,
        });
        record.failures.push(FailureRecord {
            recorded_at_unix_millis: 11_000,
            state: WorkflowState::Transcribing,
            kind: "transcription_worker".into(),
            message: "historical worker failure".into(),
        });
        for stage in [
            "recording_finalized_clean",
            "work_manifest_built",
            "transcription_started",
            "transcription_resume_prepared_3",
            "transcription_resume_applied_3",
            "transcription_completed",
        ] {
            record.checkpoints.push(CheckpointRecord {
                completed_at_unix_millis: 12_000,
                stage: stage.into(),
            });
        }
        record.validate().unwrap();
        fs::write(
            directory.join("session.json"),
            serde_json::to_vec_pretty(&record).unwrap(),
        )
        .unwrap();
        directory
    }

    #[test]
    fn historical_session_is_rebuilt_from_packets_and_returns_to_ready() {
        let directory = historical_complete_session("repair");
        let before = SessionStore::load(&directory).unwrap().record().clone();

        run(&directory, Some(ArrivalClock::parse("10/9").unwrap())).unwrap();

        let session = SessionStore::load(&directory).unwrap();
        let record = session.record();
        assert_eq!(record.state, WorkflowState::ReadyForTranscription);
        assert_eq!(
            record.format,
            crate::session::RECORDING_SESSION_FORMAT_VERSION
        );
        assert_eq!(record.files.tracks.format, 3);
        assert!(record.files.work_items.is_none() && record.files.results.is_none());
        assert_eq!(record.files.packets.format, journal::LEGACY_FORMAT_VERSION);
        assert_eq!(record.failures, before.failures);
        assert_eq!(record.stopped_at_unix_millis, before.stopped_at_unix_millis);
        assert!(record.checkpoints.starts_with(&before.checkpoints));
        assert!(!record.packet_reconstruction_pending());

        // Stale transcription authority is retained aside, not reused.
        let superseded = fs::read_dir(directory.join("transcription/superseded"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        for name in ["work-items.jsonl", "results.jsonl", "transcript.txt"] {
            assert!(superseded.join(name).is_file());
            assert!(!directory.join("transcription").join(name).exists());
        }

        let manifest = TrackManifest::read(&directory.join("tracks.json")).unwrap();
        let provenance = manifest.reconstruction.as_ref().unwrap();
        assert_eq!(provenance.attribution, "arrival_time");
        assert_eq!(
            (
                provenance.arrival_clock_numerator,
                provenance.arrival_clock_denominator
            ),
            (10, 9)
        );
        assert_eq!(provenance.packet_records, 8);
        let eleven = &manifest.tracks[0];
        assert_eq!(eleven.display_name, "Server Eleven");
        assert_eq!(eleven.role, "gm");
        let reconstruction = eleven.reconstruction.as_ref().unwrap();
        // All six packets, including the five playout never selected, form
        // one run anchored at 900 ms x 10/9 = 1 s.
        assert_eq!(reconstruction.decoded_packets, 6);
        assert_eq!(reconstruction.segments, [[48_000, 48_000 + 6 * 960]]);
        crate::verify_tracks::run(&directory).unwrap();
        assert!(!directory.join("tracks/.packet-reconstruction").exists());

        // Work items come from the reconstructed sample positions, honour
        // the transcription policy and use the new manifest.
        let lease = SessionOperationLease::acquire(&directory).unwrap();
        crate::work_items::run_with_lease(&directory, 750, 20_000, &lease).unwrap();
        drop(lease);
        let items = fs::read_to_string(directory.join(WORK_ITEM_MANIFEST_PATH)).unwrap();
        let items = items
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["discord_user_id"], "11");
        assert_eq!(items[0]["start_ms"], 1_000);
        assert_eq!(items[0]["end_ms"], 1_120);
        assert_eq!(items[0]["speaker"], "Server Eleven");
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn interrupted_publication_is_completed_by_running_reconstruct_again() {
        let directory = historical_complete_session("interrupted");
        let generation = "transcription/retranscriptions/000001";
        fs::create_dir_all(directory.join(generation)).unwrap();
        for name in ["work-items.jsonl", "results.jsonl", "transcript.txt"] {
            fs::write(directory.join(generation).join(name), b"generation one").unwrap();
        }
        SessionStore::load(&directory)
            .unwrap()
            .publish_retranscription_complete(
                13_000,
                format!("{generation}/work-items.jsonl"),
                format!("{generation}/results.jsonl"),
                format!("{generation}/transcript.txt"),
                2,
                2,
                crate::artifacts::TRANSCRIPT_FORMAT_VERSION,
            )
            .unwrap();
        // Withdrawal succeeds; the final ready publication fails.
        crate::session::fail_record_write_after(&directory, 1);
        let clock = ArrivalClock::parse("10/9").unwrap();

        assert!(run(&directory, Some(clock)).is_err());

        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert!(session.record().packet_reconstruction_pending());
        assert!(session.record().files.results.is_none());
        let error = crate::continuation::run(&directory).unwrap_err();
        assert!(error.to_string().contains("reconstruct"));
        assert!(crate::routine_recovery::run(&directory, &[]).is_err());
        assert!(crate::verify_tracks::run(&directory).is_err());
        assert!(session.record().files.work_items.is_none());
        assert!(session.record().files.transcript.is_none());

        run(&directory, Some(clock)).unwrap();
        for name in ["work-items.jsonl", "results.jsonl", "transcript.txt"] {
            assert_eq!(
                fs::read(directory.join(generation).join(name)).unwrap(),
                b"generation one"
            );
        }
        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(session.record().state, WorkflowState::ReadyForTranscription);
        crate::verify_tracks::run(&directory).unwrap();
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_shortened_journal_cannot_replace_previously_verified_audio() {
        let dir = historical_complete_session("shortened");
        run(&dir, Some(ArrivalClock::UNITY)).unwrap();
        let before = fs::read(dir.join("session.json")).unwrap();
        let audio = fs::read(dir.join("tracks/user-22.flac")).unwrap();
        let path = dir.join(PACKET_JOURNAL_FILE_NAME);
        let bytes = fs::read(&path).unwrap();
        let mut remaining = std::io::Cursor::new(&bytes);
        let format = journal::read_file_header(&mut remaining).unwrap();
        for _ in 0..7 {
            assert!(matches!(
                journal::read_record(&mut remaining, format).unwrap(),
                journal::ReadRecord::Record(_)
            ));
        }
        fs::write(path, &bytes[..remaining.position() as usize]).unwrap();
        assert!(
            run(&dir, Some(ArrivalClock::UNITY))
                .unwrap_err()
                .to_string()
                .contains("fewer records")
        );
        assert_eq!(fs::read(dir.join("session.json")).unwrap(), before);
        assert_eq!(fs::read(dir.join("tracks/user-22.flac")).unwrap(), audio);
        assert!(!dir.join("tracks/.packet-reconstruction").exists());

        let mut manifest = TrackManifest::read(&dir.join("tracks.json")).unwrap();
        manifest.tracks.pop();
        assert!(
            manifest
                .validate()
                .unwrap_err()
                .to_string()
                .contains("user set")
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn historical_recovery_requires_timing_provenance_when_the_manifest_is_lost() {
        let dir = historical_complete_session("lost-scale");
        run(&dir, Some(ArrivalClock::parse("10/9").unwrap())).unwrap();
        let mut session = SessionStore::load(&dir).unwrap();
        session
            .transition(WorkflowState::AwaitingOperator, 15_000)
            .unwrap();
        fs::remove_file(dir.join("tracks.json")).unwrap();
        let original = fs::read(dir.join("tracks/user-11.flac")).unwrap();
        let error = crate::routine_recovery::run(&dir, &[11]).unwrap_err();
        assert!(error.to_string().contains("explicit arrival scale"));
        assert_eq!(fs::read(dir.join("tracks/user-11.flac")).unwrap(), original);
        run(&dir, Some(ArrivalClock::parse("10/9").unwrap())).unwrap();
        crate::verify_tracks::run(&dir).unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn repair_preserves_existing_superseded_generations() {
        let dir = historical_complete_session("archive-collision");
        let existing = dir.join("transcription/superseded/123");
        fs::create_dir_all(&existing).unwrap();
        fs::write(existing.join("results.jsonl"), b"older").unwrap();
        let destination = supersede_transcription(&dir, 123).unwrap().unwrap();
        assert_ne!(destination, existing);
        assert_eq!(fs::read(existing.join("results.jsonl")).unwrap(), b"older");
        assert_eq!(
            fs::read(destination.join("results.jsonl")).unwrap(),
            b"stale\n"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn refusals_change_nothing() {
        let directory = historical_complete_session("refusals");
        let session_before = fs::read(directory.join("session.json")).unwrap();
        let tracks_before = fs::read(directory.join("tracks.json")).unwrap();

        // A format-1 journal needs an explicit, evidence-justified scale.
        let error = run(&directory, None).unwrap_err();
        assert!(error.to_string().contains("explicit arrival clock scale"));
        assert!(error.to_string().contains("Arrival-clock evidence"));

        // Authoritative capture loss cannot be repaired by rebuilding audio.
        let mut record: serde_json::Value = serde_json::from_slice(&session_before).unwrap();
        record["failures"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "recorded_at_unix_millis": 1,
                "state": "recording",
                "kind": "capture_authoritative_drop",
                "message": "lost packets"
            }));
        let faulted = serde_json::to_vec_pretty(&record).unwrap();
        fs::write(directory.join("session.json"), &faulted).unwrap();
        let error = run(&directory, Some(ArrivalClock::UNITY)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("authoritative recording evidence")
        );

        assert_eq!(fs::read(directory.join("session.json")).unwrap(), faulted);
        assert_eq!(
            fs::read(directory.join("tracks.json")).unwrap(),
            tracks_before
        );
        assert!(directory.join("transcription/results.jsonl").is_file());
        fs::remove_dir_all(directory).unwrap();
    }
}
