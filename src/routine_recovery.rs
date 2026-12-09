//! Operator-controlled reconstruction of routine Discord-user FLAC tracks.
//!
//! Recovery replays authoritative journals, applies timestamped transport
//! identity evidence, and publishes only explicitly selected derived tracks.
//! Explicit recovery can reopen an interrupted recording at awaiting_operator;
//! only `continue` may advance it to transcription.

use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, BufWriter},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[cfg(test)]
use std::sync::{Mutex, OnceLock};

use anyhow::{Context, Result, anyhow, bail};
use flac_codec::{
    decode::{Verified, verify},
    encode::{FlacSampleWriter, Options},
};

use crate::{
    alignment::frame_span,
    artifacts::TRACK_DIRECTORY_NAME,
    continuation::{RecoveryEvidence, requires_all_track_recovery},
    diagnostics::{CHANNELS, DecodedFrame, SAMPLE_RATE, SAMPLES_PER_TICK},
    identity::{POST_DISCONNECT_GRACE_NANOS, UserIdentity},
    operation_lease::SessionOperationLease,
    participants::ParticipantContext,
    playout,
    reconstruction::{
        ArrivalClock, ReconstructionSettings, Reconstructor, describe_track, flac_sinks,
        reconstruct_session, scan_attribution,
    },
    recover,
    session::{
        EVENT_FORMAT_VERSION, LEGACY_EVENT_FORMAT_VERSION, SessionEvent, SessionFiles, SessionStore,
    },
    track_manifest::{TrackDescription, TrackManifest, TrackState},
    verify_tracks,
};

const BITS_PER_SAMPLE: u32 = 16;
const SILENCE_BLOCK_SAMPLES: usize = 4096;
const SILENCE_BLOCK: [i32; SILENCE_BLOCK_SAMPLES] = [0; SILENCE_BLOCK_SAMPLES];
pub(crate) const RECOVERY_STARTED_PREFIX: &str = "track_recovery_started_user_";
pub(crate) const RECOVERY_COMPLETED_PREFIX: &str = "track_recovery_completed_user_";
pub(crate) const POST_DISCONNECT_TAIL_RECOVERY_COMPLETED_PREFIX: &str =
    "post_disconnect_tail_recovery_completed_user_";

/// Recover all incomplete tracks, or exactly the explicitly named users.
pub(crate) fn run(session_directory: &Path, requested_users: &[u64]) -> Result<()> {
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
    if session.record().packet_reconstruction_pending() {
        bail!(
            "an interrupted packet reconstruction has not published; run reconstruct again \
             before any other recovery"
        );
    }
    let attempted_at = unix_millis_now()?;
    session.prepare_recording_recovery(attempted_at)?;
    if session.record().uses_packet_reconstruction() {
        if session.record().files.journal_cutoff.is_none()
            && session
                .record()
                .failures
                .iter()
                .any(|f| f.kind == "recording_interrupted")
        {
            let cutoff = crate::reconstruction::interrupted_cutoff(
                &session_directory,
                &session.record().files,
            )?;
            session.publish_journal_cutoff(cutoff)?;
        }
        return recover_packet_tracks(
            &session_directory,
            &mut session,
            requested_users,
            attempted_at,
        );
    }

    let mut manifest = match recovery_manifest(&session_directory, &session) {
        Ok(manifest) => manifest,
        Err(error) => {
            let message =
                format!("routine track recovery cannot discover authoritative tracks: {error:#}");
            session.record_failure(unix_millis_now()?, "track_recovery", &message)?;
            return Err(anyhow!(message));
        }
    };
    let evidence = RecoveryEvidence::from_session(&session)?;
    let rebuild_all =
        session.record().failures.iter().any(|failure| {
            requires_all_track_recovery(failure, session.record().files.playout.format)
        });
    let mut required_rebuilds = evidence
        .started_users
        .difference(&evidence.completed_users)
        .copied()
        .collect::<HashSet<_>>();
    if rebuild_all {
        required_rebuilds.extend(manifest.tracks.iter().filter_map(|track| {
            let user_id = track
                .discord_user_id
                .parse::<u64>()
                .expect("validated numeric ID");
            (!evidence.completed_users.contains(&user_id)).then_some(user_id)
        }));
    }
    let targets = select_targets_with_required(&manifest, requested_users, &required_rebuilds)?;
    session.record_checkpoints(
        attempted_at,
        targets
            .iter()
            .map(|user_id| format!("{RECOVERY_STARTED_PREFIX}{user_id}")),
    )?;

    let tail_recovered_users = match recover_selected(
        &session_directory,
        &session.record().files,
        &mut manifest,
        &targets,
    ) {
        Ok(users) => users,
        Err(error) => {
            let message = format!(
                "routine track recovery for Discord users {} failed: {error:#}",
                display_user_ids(&targets)
            );
            if let Err(record_error) =
                session.record_failure(unix_millis_now()?, "track_recovery", &message)
            {
                return Err(anyhow!(
                    "{message}; additionally failed to record that recovery failure: {record_error}"
                ));
            }
            return Err(anyhow!(message));
        }
    };

    if let Err(error) = session.record_checkpoints(
        unix_millis_now()?,
        targets
            .iter()
            .map(|user_id| format!("{RECOVERY_COMPLETED_PREFIX}{user_id}"))
            .chain(tail_recovered_users.iter().map(|user_id| {
                format!("{POST_DISCONNECT_TAIL_RECOVERY_COMPLETED_PREFIX}{user_id}")
            })),
    ) {
        let message = format!(
            "recovered routine tracks for Discord users {}, but failed to record the durable recovery result: {error}",
            display_user_ids(&targets)
        );
        let _ = session.record_failure(unix_millis_now()?, "track_recovery", &message);
        return Err(anyhow!(message));
    }

    println!(
        "Recovered routine FLAC tracks for Discord users {}. Session remains awaiting operator action.",
        display_user_ids(&targets)
    );
    Ok(())
}

/// Discover attributable speakers from journals rather than requiring a
/// previously published derived manifest. Never replace malformed metadata.
fn recovery_manifest(directory: &Path, session: &SessionStore) -> Result<TrackManifest> {
    let record = session.record();
    let path = directory.join(&record.files.tracks.path);
    let mut manifest = match TrackManifest::read(&path) {
        Ok(manifest) => manifest,
        Err(error) if error.kind() == io::ErrorKind::NotFound => TrackManifest::new_with_format(
            record.files.tracks.format,
            record.session_id.clone(),
            Vec::new(),
        ),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to read track manifest {}", path.display()));
        }
    };
    if manifest.session_id != record.session_id || manifest.format != record.files.tracks.format {
        bail!("track manifest does not match session.json identity or format");
    }
    let participants = ParticipantContext::load(&directory.join(&record.files.participants.path))?;
    if participants.format_version() != record.files.participants.format {
        bail!("participant snapshot format does not match session.json");
    }
    let timeline = MappingTimeline::read_for_session(
        &directory.join(&record.files.events.path),
        record.files.playout.format,
    )?;
    let mut speakers = HashMap::<u64, HashSet<u32>>::new();
    let summary = recover::replay_activity_session_files(directory, &record.files, |activity| {
        if let Some(user) =
            timeline.resolve(activity.ssrc, activity.elapsed_nanos, activity.routing)?
        {
            speakers.entry(user).or_default().insert(activity.ssrc);
        }
        Ok(())
    })?;
    if summary.truncated_packet_tail
        || summary.truncated_playout_tail
        || summary.skipped_undecoded > 0
    {
        bail!(
            "authoritative packet/playout journals are truncated or lack decoded-sample evidence"
        );
    }
    let existing = manifest
        .tracks
        .iter()
        .map(|track| {
            track
                .discord_user_id
                .parse::<u64>()
                .expect("validated numeric ID")
        })
        .collect::<HashSet<_>>();
    for (user, ssrcs) in speakers {
        if existing.contains(&user) {
            continue;
        }
        let participant = participants.get(user);
        let role = participant
            .map(|p| p.role.clone())
            .unwrap_or_else(|| participants.default_role().to_owned());
        let character = participant.and_then(|p| p.character.clone());
        let display_name = timeline
            .display_names
            .get(&user)
            .cloned()
            .unwrap_or_else(|| user.to_string());
        let mut source_ssrcs = ssrcs.into_iter().collect::<Vec<_>>();
        source_ssrcs.sort_unstable();
        manifest.tracks.push(TrackDescription::new(
            user,
            display_name,
            role,
            character,
            format!("{TRACK_DIRECTORY_NAME}/user-{user}.flac.part"),
            TrackState::Incomplete,
            0,
            source_ssrcs,
            Some("missing_track_manifest_entry".to_owned()),
        ));
    }
    manifest.tracks.sort_unstable_by_key(|track| {
        track
            .discord_user_id
            .parse::<u64>()
            .expect("validated numeric ID")
    });
    manifest.validate()?;
    Ok(manifest)
}

#[cfg(test)]
fn select_targets(manifest: &TrackManifest, requested_users: &[u64]) -> Result<Vec<u64>> {
    select_targets_with_required(manifest, requested_users, &HashSet::new())
}

fn select_targets_with_required(
    manifest: &TrackManifest,
    requested_users: &[u64],
    required_rebuilds: &HashSet<u64>,
) -> Result<Vec<u64>> {
    let available = manifest
        .tracks
        .iter()
        .map(|track| {
            track
                .discord_user_id
                .parse::<u64>()
                .expect("validated track manifest contains numeric Discord IDs")
        })
        .collect::<HashSet<_>>();

    let mut targets = if requested_users.is_empty() {
        manifest
            .tracks
            .iter()
            .filter(|track| {
                track.state == TrackState::Incomplete
                    || required_rebuilds.contains(
                        &track
                            .discord_user_id
                            .parse::<u64>()
                            .expect("validated numeric ID"),
                    )
            })
            .map(|track| {
                track
                    .discord_user_id
                    .parse::<u64>()
                    .expect("validated track manifest contains numeric Discord IDs")
            })
            .collect::<Vec<_>>()
    } else {
        requested_users.to_vec()
    };
    targets.sort_unstable();
    targets.dedup();

    if targets.is_empty() {
        bail!("session has no incomplete routine tracks to recover");
    }
    if let Some(missing) = targets.iter().find(|user_id| !available.contains(user_id)) {
        bail!("Discord user {missing} has no entry in tracks.json");
    }
    Ok(targets)
}

fn recover_selected(
    session_directory: &Path,
    files: &SessionFiles,
    manifest: &mut TrackManifest,
    targets: &[u64],
) -> Result<Vec<u64>> {
    let timeline = MappingTimeline::read_for_session(
        &session_directory.join(&files.events.path),
        files.playout.format,
    )?;
    let target_set = targets.iter().copied().collect::<HashSet<_>>();
    let mut tail_recovered_users = timeline
        .post_disconnect_tail_recovery_users()
        .intersection(&target_set)
        .copied()
        .collect::<Vec<_>>();
    tail_recovered_users.sort_unstable();
    let track_directory = session_directory.join(TRACK_DIRECTORY_NAME);
    fs::create_dir_all(&track_directory)?;
    let mut output = RecoveredTracks::new(
        &track_directory,
        target_set,
        playout::uses_absolute_alignment(files.playout.format),
    );

    let summary = recover::replay_session_files(session_directory, files, |frame, routing| {
        let Some(user_id) = timeline.resolve(frame.ssrc, frame.elapsed_nanos, routing)? else {
            return Ok(());
        };
        output.write_frame(user_id, frame)
    })?;

    if summary.truncated_packet_tail || summary.truncated_playout_tail {
        bail!("authoritative packet or playout journal has a truncated tail");
    }
    if summary.skipped_undecoded > 0 {
        bail!(
            "playout journal contains {} decisions without decoded-sample evidence",
            summary.skipped_undecoded
        );
    }

    let recovered = output.finalize(targets)?;
    publish_recovered_tracks(session_directory, manifest, recovered)?;
    Ok(tail_recovered_users)
}

fn publish_recovered_tracks(
    session_directory: &Path,
    manifest: &mut TrackManifest,
    recovered: Vec<RecoveredTrack>,
) -> Result<()> {
    publish_track_files(session_directory, &recovered)?;

    for track in recovered {
        let description = manifest
            .tracks
            .iter_mut()
            .find(|description| description.discord_user_id == track.user_id.to_string())
            .expect("selected recovery user was validated against the manifest");
        description.path = format!("{TRACK_DIRECTORY_NAME}/user-{}.flac", track.user_id);
        description.state = TrackState::Complete;
        description.length_samples = track.length_samples;
        description.source_ssrcs.clone_from(&track.source_ssrcs);
        description.abandonment_reason = None;
        description.last_contiguous_sample = None;
    }
    manifest.write(session_directory)?;
    Ok(())
}

/// Move verified temporary tracks through the normal `.part` -> `.flac`
/// lifecycle, synchronising the directory at each step.
fn publish_track_files(session_directory: &Path, recovered: &[RecoveredTrack]) -> Result<()> {
    let track_directory = session_directory.join(TRACK_DIRECTORY_NAME);

    for track in recovered {
        let part_path = track_directory.join(format!("user-{}.flac.part", track.user_id));
        let final_path = track_directory.join(format!("user-{}.flac", track.user_id));

        // The verified temporary file atomically replaces any old partial
        // track before following the normal `.part` -> `.flac` publication.
        fs::rename(&track.temporary_path, &part_path).with_context(|| {
            format!(
                "failed to publish recovered partial track {}",
                part_path.display()
            )
        })?;
        sync_track_directory(&track_directory)?;
        fs::rename(&part_path, &final_path).with_context(|| {
            format!(
                "failed to finalise recovered track {}",
                final_path.display()
            )
        })?;
        if let Err(sync_error) = sync_track_directory(&track_directory) {
            let rollback = fs::rename(&final_path, &part_path)
                .and_then(|()| sync_track_directory(&track_directory));
            return Err(match rollback {
                Ok(()) => anyhow!(
                    "recovered track directory sync failed after publishing {}: {sync_error}; \
                     publication was rolled back to {}",
                    final_path.display(),
                    part_path.display()
                ),
                Err(rollback_error) => anyhow!(
                    "recovered track directory sync failed after publishing {}: {sync_error}; \
                     rollback to {} also failed: {rollback_error}",
                    final_path.display(),
                    part_path.display()
                ),
            });
        }
    }
    Ok(())
}

/// Packet-authoritative recovery: rebuild the selected users' tracks with the
/// shared packet reconstruction, using the timing treatment recorded by the
/// existing manifest, and publish matching activity and provenance.
fn recover_packet_tracks(
    session_directory: &Path,
    session: &mut SessionStore,
    requested_users: &[u64],
    attempted_at: u64,
) -> Result<()> {
    let record = session.record().clone();
    let prepared = (|| -> Result<_> {
        let manifest_path = session_directory.join(&record.files.tracks.path);
        let existing = match TrackManifest::read(&manifest_path) {
            Ok(manifest) => {
                if manifest.session_id != record.session_id
                    || manifest.format != record.files.tracks.format
                {
                    bail!("track manifest does not match session.json identity or format");
                }
                Some(manifest)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("failed to read track manifest {}", manifest_path.display())
                });
            }
        };
        let clock = match existing
            .as_ref()
            .and_then(|manifest| manifest.reconstruction.as_ref())
        {
            Some(provenance) => ArrivalClock::new(
                provenance.arrival_clock_numerator,
                provenance.arrival_clock_denominator,
            )?,
            None if record.files.packets.format == crate::journal::LEGACY_FORMAT_VERSION => bail!(
                "missing historical timing provenance; run reconstruct with an explicit arrival scale"
            ),
            None => ArrivalClock::UNITY,
        };
        let participants =
            ParticipantContext::load(&session_directory.join(&record.files.participants.path))?;
        if participants.format_version() != record.files.participants.format {
            bail!("participant snapshot format does not match session.json");
        }
        let scan = scan_attribution(session_directory, &record.files, clock)?;
        if let Some(previous) = existing.as_ref().and_then(|m| m.reconstruction.as_ref()) {
            if previous.algorithm != crate::reconstruction::ALGORITHM_VERSION {
                bail!("run reconstruct to upgrade all tracks to the current ordering algorithm");
            }
            if scan.provenance.packet_records < previous.packet_records {
                bail!("packet journal contains fewer records than the published reconstruction");
            }
        }
        if let Some(unattributed) = scan.unattributed_description() {
            bail!("packets have no positive Discord user attribution: {unattributed}");
        }
        // Discover every attributable speaker from the journals; the derived
        // manifest is not evidence that it lists them all.
        let mut tracks = existing
            .map(|manifest| manifest.tracks)
            .unwrap_or_default()
            .into_iter()
            .map(|track| (track.user_id(), track))
            .collect::<HashMap<_, _>>();
        for track in &scan.tracks {
            tracks.entry(track.discord_user_id).or_insert_with(|| {
                let mut description = describe_track(
                    track,
                    &participants,
                    Some("missing_track_manifest_entry".to_owned()),
                );
                description.reconstruction = None;
                description.length_samples = 0;
                description.last_contiguous_sample = Some(0);
                description
            });
        }
        let selection = TrackManifest::new_with_format(
            record.files.tracks.format,
            record.session_id.clone(),
            tracks.values().cloned().collect(),
        );
        Ok((clock, participants, selection))
    })();
    let (clock, participants, selection) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            let message =
                format!("routine track recovery cannot discover authoritative tracks: {error:#}");
            session.record_failure(unix_millis_now()?, "track_recovery", &message)?;
            return Err(anyhow!(message));
        }
    };

    let evidence = RecoveryEvidence::from_session(session)?;
    let rebuild_all = record
        .failures
        .iter()
        .any(|failure| requires_all_track_recovery(failure, record.files.playout.format));
    let mut required_rebuilds = evidence
        .started_users
        .difference(&evidence.completed_users)
        .copied()
        .collect::<HashSet<_>>();
    if rebuild_all {
        required_rebuilds.extend(
            selection
                .tracks
                .iter()
                .map(TrackDescription::user_id)
                .filter(|user_id| !evidence.completed_users.contains(user_id)),
        );
    }
    let targets = select_targets_with_required(&selection, requested_users, &required_rebuilds)?;
    session.record_checkpoints(
        attempted_at,
        targets
            .iter()
            .map(|user_id| format!("{RECOVERY_STARTED_PREFIX}{user_id}")),
    )?;

    let published = rebuild_packet_tracks(
        session_directory,
        &record,
        clock,
        &participants,
        selection,
        &targets,
    );
    if let Err(error) = published {
        let message = format!(
            "routine track recovery for Discord users {} failed: {error:#}",
            display_user_ids(&targets)
        );
        if let Err(record_error) =
            session.record_failure(unix_millis_now()?, "track_recovery", &message)
        {
            return Err(anyhow!(
                "{message}; additionally failed to record that recovery failure: {record_error}"
            ));
        }
        return Err(anyhow!(message));
    }
    if let Err(error) = session.record_checkpoints(
        unix_millis_now()?,
        targets
            .iter()
            .map(|user_id| format!("{RECOVERY_COMPLETED_PREFIX}{user_id}")),
    ) {
        let message = format!(
            "recovered routine tracks for Discord users {}, but failed to record the durable recovery result: {error}",
            display_user_ids(&targets)
        );
        let _ = session.record_failure(unix_millis_now()?, "track_recovery", &message);
        return Err(anyhow!(message));
    }
    println!(
        "Recovered routine FLAC tracks for Discord users {} from the packet journal. \
         Session remains awaiting operator action.",
        display_user_ids(&targets)
    );
    Ok(())
}

fn rebuild_packet_tracks(
    session_directory: &Path,
    record: &crate::session::SessionRecord,
    clock: ArrivalClock,
    participants: &ParticipantContext,
    mut manifest: TrackManifest,
    targets: &[u64],
) -> Result<()> {
    let track_directory = session_directory.join(TRACK_DIRECTORY_NAME);
    fs::create_dir_all(&track_directory)?;
    let temporary_paths = targets
        .iter()
        .map(|user_id| track_directory.join(format!("user-{user_id}.flac.part.recovering")))
        .collect::<Vec<_>>();
    if let Some(stale) = temporary_paths.iter().find(|path| path.exists()) {
        bail!(
            "stale recovery output exists at {}; inspect or remove it before retrying",
            stale.display()
        );
    }
    let mut temporary = TemporaryTracks(temporary_paths);
    let target_set = targets.iter().copied().collect::<HashSet<_>>();
    let sink_directory = track_directory.clone();
    let outcome = reconstruct_session(
        session_directory,
        &record.files,
        Reconstructor::new(
            ReconstructionSettings {
                clock,
                packet_journal_format: record.files.packets.format,
            },
            Some(flac_sinks(move |user| {
                target_set
                    .contains(&user)
                    .then(|| sink_directory.join(format!("user-{user}.flac.part.recovering")))
            })),
        ),
    )?;
    if let Some(unattributed) = outcome.unattributed_description() {
        bail!("packets have no positive Discord user attribution: {unattributed}");
    }

    let mut recovered = Vec::new();
    for user_id in targets {
        let track = outcome
            .tracks
            .iter()
            .find(|track| track.discord_user_id == *user_id)
            .ok_or_else(|| {
                anyhow!("packet journal contains no attributed audio for Discord user {user_id}")
            })?;
        if let Some(failure) = &track.failure {
            bail!("Discord user {user_id}: {failure}");
        }
        if track.no_decodable_audio() {
            *manifest
                .tracks
                .iter_mut()
                .find(|d| d.user_id() == *user_id)
                .unwrap() = describe_track(track, participants, None);
            continue;
        }
        if !track.written {
            bail!("Discord user {user_id}: no track was written");
        }
        let path = track_directory.join(format!("user-{user_id}.flac.part.recovering"));
        verify_tracks::verify_track_file(&path, track.length_samples)?;
        recovered.push(RecoveredTrack {
            user_id: *user_id,
            temporary_path: path,
            length_samples: track.length_samples,
            source_ssrcs: track.source_ssrcs.clone(),
        });
        let description = manifest
            .tracks
            .iter_mut()
            .find(|description| description.user_id() == *user_id)
            .expect("targets were selected from the manifest");
        *description = describe_track(track, participants, None);
    }
    publish_track_files(session_directory, &recovered)?;
    for track in &manifest.tracks {
        if track.state == TrackState::NoDecodableAudio && targets.contains(&track.user_id()) {
            crate::reconstruction::remove_no_audio_files(&track_directory, track.user_id())?;
        }
    }
    // The published files are no longer temporary.
    temporary.0.clear();
    let manifest = TrackManifest::new_packet_reconstructed(
        record.session_id.clone(),
        outcome.provenance,
        manifest.tracks,
    );
    manifest.write(session_directory)?;
    Ok(())
}

/// Removes temporary recovery output unless publication consumed it.
struct TemporaryTracks(Vec<PathBuf>);

impl Drop for TemporaryTracks {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

fn sync_track_directory(directory: &Path) -> io::Result<()> {
    #[cfg(test)]
    inject_directory_sync_failure_if_due(directory)?;
    File::open(directory)?.sync_all()
}

#[cfg(test)]
static DIRECTORY_SYNC_FAILURES: OnceLock<Mutex<HashMap<PathBuf, usize>>> = OnceLock::new();

#[cfg(test)]
fn fail_directory_sync_after(directory: &Path, successful_syncs_before_failure: usize) {
    DIRECTORY_SYNC_FAILURES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(directory.to_path_buf(), successful_syncs_before_failure);
}

#[cfg(test)]
fn inject_directory_sync_failure_if_due(directory: &Path) -> io::Result<()> {
    let mut failures = DIRECTORY_SYNC_FAILURES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(remaining) = failures.get_mut(directory) else {
        return Ok(());
    };
    if *remaining > 0 {
        *remaining -= 1;
        return Ok(());
    }
    failures.remove(directory);
    Err(io::Error::other(
        "injected recovered track directory sync failure",
    ))
}

#[derive(Clone, Copy)]
struct MappingInterval {
    start_nanos: u64,
    end_nanos: u64,
    user_id: u64,
}

#[derive(Clone, Copy)]
struct RetiredMappingInterval {
    interval: MappingInterval,
    disconnected_at_nanos: u64,
    expires_at_nanos: u64,
}

#[derive(Clone, Copy)]
struct OrderedMapping {
    event_position: u64,
    user_id: u64,
    retired_until: Option<u64>,
}

#[derive(Default)]
pub(crate) struct MappingTimeline {
    intervals: HashMap<u32, Vec<MappingInterval>>,
    ordered: HashMap<u32, Vec<OrderedMapping>>,
    event_count: u64,
    ordered_routing: bool,
    display_names: HashMap<u64, String>,
    unresolved_ssrcs: HashSet<u32>,
    post_disconnect_tail_recovery_users: HashSet<u64>,
}

impl MappingTimeline {
    #[cfg(test)]
    fn read(path: &Path) -> Result<Self> {
        Self::read_for_session(path, playout::PREVIOUS_FORMAT_VERSION)
    }

    pub(crate) fn read_for_session(path: &Path, playout_format: u16) -> Result<Self> {
        let bytes = fs::read(path)
            .with_context(|| format!("failed to read event journal {}", path.display()))?;
        let mut builder = MappingBuilder::default();
        builder.timeline.ordered_routing = playout::uses_absolute_alignment(playout_format);

        for (line_index, line) in bytes.split_inclusive(|byte| *byte == b'\n').enumerate() {
            if !line.ends_with(b"\n") {
                bail!(
                    "event journal {} has a truncated final record",
                    path.display()
                );
            }
            let event: SessionEvent =
                serde_json::from_slice(line.strip_suffix(b"\n").expect("line ending checked"))
                    .with_context(|| {
                        format!(
                            "invalid event record on line {} in {}",
                            line_index + 1,
                            path.display()
                        )
                    })?;
            builder.observe(event, line_index + 1, path)?;
            builder.timeline.event_count = (line_index + 1) as u64;
        }

        Ok(builder.finish())
    }

    pub(crate) fn resolve(
        &self,
        ssrc: u32,
        elapsed_nanos: u64,
        routing: Option<playout::RoutingStamp>,
    ) -> Result<Option<u64>> {
        if !self.ordered_routing {
            return Ok(self.user_at(ssrc, elapsed_nanos));
        }
        let stamp = routing.ok_or_else(|| anyhow!("missing format-3 routing stamp"))?;
        if stamp.event_position > self.event_count {
            bail!(
                "playout references event position {} beyond journal length {}",
                stamp.event_position,
                self.event_count
            );
        }
        let Some(mappings) = self.ordered.get(&ssrc) else {
            return Ok(None);
        };
        // The last transition in the prefix is the state seen by live routing.
        // If there was no owner, only subsequent positive mapping evidence can
        // identify pending audio; never extend an expired retired mapping.
        let split = mappings.partition_point(|m| m.event_position <= stamp.event_position);
        if let Some(mapping) = split.checked_sub(1).map(|i| &mappings[i]) {
            if mapping
                .retired_until
                .is_none_or(|until| stamp.elapsed_nanos < until)
            {
                return Ok(Some(mapping.user_id));
            }
        }
        Ok(mappings[split..]
            .iter()
            .find(|m| m.retired_until.is_none())
            .map(|m| m.user_id))
    }

    fn user_at(&self, ssrc: u32, elapsed_nanos: u64) -> Option<u64> {
        self.intervals.get(&ssrc).and_then(|intervals| {
            intervals
                .iter()
                .find(|interval| {
                    interval.start_nanos <= elapsed_nanos && elapsed_nanos < interval.end_nanos
                })
                .map(|interval| interval.user_id)
        })
    }

    pub(crate) fn unresolved_ssrcs(&self) -> &HashSet<u32> {
        &self.unresolved_ssrcs
    }

    pub(crate) fn post_disconnect_tail_recovery_users(&self) -> &HashSet<u64> {
        &self.post_disconnect_tail_recovery_users
    }
}

#[derive(Default)]
struct MappingBuilder {
    timeline: MappingTimeline,
    current: HashMap<u32, MappingInterval>,
    retired: HashMap<u32, RetiredMappingInterval>,
}

impl MappingBuilder {
    fn observe(&mut self, event: SessionEvent, line: usize, path: &Path) -> Result<()> {
        match event {
            SessionEvent::SpeakerMapping {
                format,
                elapsed_nanos,
                ssrc,
                user_id,
                ..
            } => {
                if !matches!(format, LEGACY_EVENT_FORMAT_VERSION | EVENT_FORMAT_VERSION) {
                    bail!(
                        "unsupported event format {format} on line {line} in {}",
                        path.display()
                    );
                }
                let Some(user_id) = user_id else {
                    return Ok(());
                };
                let user_id = parse_user_id(&user_id)?;
                if self.timeline.ordered_routing {
                    self.timeline
                        .ordered
                        .entry(ssrc)
                        .or_default()
                        .push(OrderedMapping {
                            event_position: line as u64,
                            user_id,
                            retired_until: None,
                        });
                }
                self.timeline.unresolved_ssrcs.remove(&ssrc);
                if self
                    .current
                    .get(&ssrc)
                    .is_some_and(|current| current.user_id == user_id)
                {
                    return Ok(());
                }

                let start_nanos = if let Some(current) = self.current.remove(&ssrc) {
                    self.close(ssrc, current, elapsed_nanos);
                    elapsed_nanos
                } else if let Some(retired) = self.retired.remove(&ssrc) {
                    let retirement_end = elapsed_nanos.min(retired.expires_at_nanos);
                    self.close(ssrc, retired.interval, retirement_end);
                    retirement_end
                } else {
                    0
                };
                self.current.insert(
                    ssrc,
                    MappingInterval {
                        start_nanos,
                        end_nanos: u64::MAX,
                        user_id,
                    },
                );
            }
            SessionEvent::UserDisconnected {
                format,
                elapsed_nanos,
                user_id,
            } => {
                require_event_format(format, line, path)?;
                let user_id = parse_user_id(&user_id)?;
                let ssrcs = self
                    .current
                    .iter()
                    .filter_map(|(ssrc, interval)| (interval.user_id == user_id).then_some(*ssrc))
                    .collect::<Vec<_>>();
                for ssrc in ssrcs {
                    let interval = self
                        .current
                        .remove(&ssrc)
                        .expect("mapped SSRC was collected above");
                    let expires_at_nanos =
                        elapsed_nanos.saturating_add(POST_DISCONNECT_GRACE_NANOS);
                    if self.timeline.ordered_routing {
                        self.timeline
                            .ordered
                            .entry(ssrc)
                            .or_default()
                            .push(OrderedMapping {
                                event_position: line as u64,
                                user_id,
                                retired_until: Some(expires_at_nanos),
                            });
                    }
                    self.retired.insert(
                        ssrc,
                        RetiredMappingInterval {
                            interval,
                            disconnected_at_nanos: elapsed_nanos,
                            expires_at_nanos,
                        },
                    );
                }
            }
            SessionEvent::UserIdentity {
                format,
                user_id,
                server_display_name,
                global_display_name,
                username,
                ..
            } => {
                require_event_format(format, line, path)?;
                let discord_user_id = parse_user_id(&user_id)?;
                let identity = UserIdentity {
                    discord_user_id,
                    server_display_name,
                    global_display_name,
                    username,
                };
                self.timeline.display_names.insert(
                    discord_user_id,
                    identity
                        .display_name()
                        .map(str::to_owned)
                        .unwrap_or(user_id),
                );
            }
            SessionEvent::UnresolvedSsrcAbandoned {
                format,
                elapsed_nanos,
                ssrc,
                first_tick,
                last_tick,
                ..
            } => {
                require_event_format(format, line, path)?;
                let legacy_tail_user = if self.timeline.ordered_routing {
                    None
                } else {
                    self.legacy_disconnect_tail_user(ssrc, elapsed_nanos, first_tick, last_tick)
                };
                if let Some(user_id) = legacy_tail_user {
                    self.timeline
                        .post_disconnect_tail_recovery_users
                        .insert(user_id);
                } else {
                    self.timeline.unresolved_ssrcs.insert(ssrc);
                }
            }
        }
        Ok(())
    }

    fn close(&mut self, ssrc: u32, mut interval: MappingInterval, end_nanos: u64) {
        interval.end_nanos = end_nanos.max(interval.start_nanos);
        self.timeline
            .intervals
            .entry(ssrc)
            .or_default()
            .push(interval);
    }

    fn legacy_disconnect_tail_user(
        &self,
        ssrc: u32,
        abandonment_nanos: u64,
        first_tick: u64,
        last_tick: u64,
    ) -> Option<u64> {
        let Some(retired) = self.retired.get(&ssrc) else {
            return None;
        };
        let Some(first_frame_nanos) = last_tick
            .checked_sub(first_tick)
            .and_then(|tick_span| tick_span.checked_mul(nanos_per_tick()))
            .and_then(|tick_span_nanos| abandonment_nanos.checked_sub(tick_span_nanos))
        else {
            return None;
        };
        (retired.disconnected_at_nanos <= first_frame_nanos
            && first_frame_nanos < retired.expires_at_nanos)
            .then_some(retired.interval.user_id)
    }

    fn finish(mut self) -> MappingTimeline {
        for (ssrc, interval) in std::mem::take(&mut self.current) {
            self.timeline
                .intervals
                .entry(ssrc)
                .or_default()
                .push(interval);
        }
        for (ssrc, retired) in std::mem::take(&mut self.retired) {
            self.close(ssrc, retired.interval, retired.expires_at_nanos);
        }
        self.timeline
    }
}

const fn nanos_per_tick() -> u64 {
    1_000_000_000 * SAMPLES_PER_TICK / SAMPLE_RATE as u64
}

fn require_event_format(format: u16, line: usize, path: &Path) -> Result<()> {
    if format != EVENT_FORMAT_VERSION {
        bail!(
            "unsupported event format {format} on line {line} in {}",
            path.display()
        );
    }
    Ok(())
}

fn parse_user_id(value: &str) -> Result<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|user_id| *user_id != 0)
        .ok_or_else(|| anyhow!("invalid Discord user ID {value:?} in event journal"))
}

struct RecoveredTracks {
    directory: PathBuf,
    targets: HashSet<u64>,
    tracks: HashMap<u64, RecoveryTrackWriter>,
    absolute_alignment: bool,
}

impl RecoveredTracks {
    fn new(directory: &Path, targets: HashSet<u64>, absolute_alignment: bool) -> Self {
        Self {
            directory: directory.to_path_buf(),
            targets,
            tracks: HashMap::new(),
            absolute_alignment,
        }
    }

    fn write_frame(&mut self, user_id: u64, frame: DecodedFrame) -> Result<()> {
        if !self.targets.contains(&user_id) {
            return Ok(());
        }
        if !self.tracks.contains_key(&user_id) {
            self.tracks.insert(
                user_id,
                RecoveryTrackWriter::create(&self.directory, user_id)?,
            );
        }
        self.tracks
            .get_mut(&user_id)
            .expect("recovery writer was inserted above")
            .write_frame(frame, self.absolute_alignment)?;
        Ok(())
    }

    fn finalize(mut self, targets: &[u64]) -> Result<Vec<RecoveredTrack>> {
        for user_id in targets {
            if !self.tracks.contains_key(user_id) {
                bail!(
                    "authoritative journals contain no attributed PCM for Discord user {user_id}"
                );
            }
        }

        let mut recovered = Vec::with_capacity(self.tracks.len());
        for (user_id, writer) in self.tracks.drain() {
            recovered.push(writer.finalize(user_id)?);
        }
        recovered.sort_unstable_by_key(|track| track.user_id);
        Ok(recovered)
    }
}

struct RecoveryTrackWriter {
    writer: Option<FlacSampleWriter<BufWriter<File>>>,
    temporary_path: PathBuf,
    keep_temporary: bool,
    next_tick: u64,
    length_samples: u64,
    source_ssrcs: HashSet<u32>,
    sample_buffer: Vec<i32>,
}

impl RecoveryTrackWriter {
    fn create(directory: &Path, user_id: u64) -> Result<Self> {
        let temporary_path = directory.join(format!("user-{user_id}.flac.part.recovering"));
        if temporary_path.exists() {
            bail!(
                "stale recovery output exists at {}; inspect or remove it before retrying",
                temporary_path.display()
            );
        }
        let writer = FlacSampleWriter::create(
            &temporary_path,
            Options::default(),
            SAMPLE_RATE,
            BITS_PER_SAMPLE,
            CHANNELS as u8,
            None,
        )
        .map_err(io::Error::other)?;
        Ok(Self {
            writer: Some(writer),
            temporary_path,
            keep_temporary: false,
            next_tick: 0,
            length_samples: 0,
            source_ssrcs: HashSet::new(),
            sample_buffer: Vec::with_capacity(SAMPLES_PER_TICK as usize),
        })
    }

    fn write_frame(&mut self, frame: DecodedFrame, absolute_alignment: bool) -> Result<()> {
        let span = frame_span(
            absolute_alignment,
            frame.tick,
            self.next_tick,
            self.length_samples,
            frame.samples.len() as u64,
        )?;
        self.write_silence(span.silence)?;
        self.sample_buffer.clear();
        self.sample_buffer
            .extend(frame.samples.iter().map(|sample| i32::from(*sample)));
        self.writer
            .as_mut()
            .expect("recovery writer exists until finalisation")
            .write(&self.sample_buffer)
            .map_err(io::Error::other)?;

        self.length_samples = span.source_end;
        self.next_tick = frame
            .tick
            .checked_add(1)
            .ok_or_else(|| anyhow!("recovered FLAC tick counter overflow"))?;
        self.source_ssrcs.insert(frame.ssrc);
        Ok(())
    }

    fn write_silence(&mut self, mut samples: u64) -> Result<()> {
        while samples > 0 {
            let length = usize::try_from(samples.min(SILENCE_BLOCK_SAMPLES as u64))
                .expect("fixed silence block length fits usize");
            self.writer
                .as_mut()
                .expect("recovery writer exists until finalisation")
                .write(&SILENCE_BLOCK[..length])
                .map_err(io::Error::other)?;
            samples -= length as u64;
        }
        Ok(())
    }

    fn finalize(mut self, user_id: u64) -> Result<RecoveredTrack> {
        let path = self.temporary_path.clone();
        self.writer
            .take()
            .expect("recovery writer exists until finalisation")
            .finalize()
            .map_err(io::Error::other)?;
        OpenOptions::new().write(true).open(&path)?.sync_all()?;
        match verify(&path).map_err(io::Error::other)? {
            Verified::MD5Match => {}
            Verified::MD5Mismatch => bail!("FLAC PCM MD5 mismatch in {}", path.display()),
            Verified::NoMD5 => bail!("FLAC contains no PCM MD5 in {}", path.display()),
        }

        let mut source_ssrcs = self.source_ssrcs.iter().copied().collect::<Vec<_>>();
        source_ssrcs.sort_unstable();
        self.keep_temporary = true;
        Ok(RecoveredTrack {
            user_id,
            temporary_path: path,
            length_samples: self.length_samples,
            source_ssrcs,
        })
    }
}

impl Drop for RecoveryTrackWriter {
    fn drop(&mut self) {
        // Failed attempts must not leave a file which looks like the normal
        // incomplete-track artefact.
        if !self.keep_temporary {
            let _ = fs::remove_file(&self.temporary_path);
        }
    }
}

struct RecoveredTrack {
    user_id: u64,
    temporary_path: PathBuf,
    length_samples: u64,
    source_ssrcs: Vec<u32>,
}

impl Drop for RecoveredTrack {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.temporary_path);
    }
}

fn display_user_ids(user_ids: &[u64]) -> String {
    user_ids
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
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
    use std::{
        env, process,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;
    use crate::{
        artifacts::{
            EVENT_JOURNAL_FILE_NAME, PACKET_JOURNAL_FILE_NAME, PARTICIPANT_SNAPSHOT_FILE_NAME,
            PLAYOUT_JOURNAL_FILE_NAME, TRACK_MANIFEST_FILE_NAME,
        },
        journal,
        participants::ParticipantContext,
        playout::{self, PlayoutDecision, PlayoutRecord},
        session::{NewSession, SessionStore, WorkflowState, write_event},
        track_manifest::TrackDescription,
    };

    #[test]
    fn interrupted_packet_capture_publishes_only_its_durable_prefix() {
        use crate::reconstruction::tests::{opus_frames, packet};
        for dangling_event in [false, true] {
            let dir = test_directory("durable-packet-prefix");
            SessionStore::create(
                &dir,
                NewSession {
                    session_id: "interrupted",
                    started_at_unix_millis: 1_000,
                    configuration_version: 1,
                    guild_id: "123",
                    channel_id: "456",
                    participants: &ParticipantContext::empty_for_test(),
                },
            )
            .unwrap();
            let mut events = Vec::new();
            for (ssrc, owner) in [(100, "11"), (200, "22")] {
                write_event(
                    &mut events,
                    &SessionEvent::speaker_mapping(1, ssrc, Some(owner.into()), 1),
                )
                .unwrap();
            }
            events.extend_from_slice(br#"{"format":"#);
            fs::write(dir.join(EVENT_JOURNAL_FILE_NAME), &events).unwrap();

            let frames = opus_frames(2);
            let mut packets = Vec::new();
            journal::write_file_header(&mut packets).unwrap();
            for record in [
                packet(100, 1, 0, 100, &frames[0], Some(2)),
                packet(200, 1, 0, 110, &[], Some(2)),
            ] {
                journal::write_record(&mut packets, &record).unwrap();
            }
            let end = packets.len() as u64;
            let position = if dangling_event { 3 } else { 2 };
            journal::write_record(
                &mut packets,
                &packet(100, 2, 960, 120, &frames[1], Some(position)),
            )
            .unwrap();
            if !dangling_event {
                packets.pop();
            }
            fs::write(dir.join(PACKET_JOURNAL_FILE_NAME), &packets).unwrap();

            if dangling_event {
                let tracks = dir.join(TRACK_DIRECTORY_NAME);
                fs::create_dir_all(&tracks).unwrap();
                let stale = tracks.join("user-11.flac.part.recovering");
                fs::write(&stale, b"existing recovery output").unwrap();
                assert!(
                    run(&dir, &[])
                        .unwrap_err()
                        .to_string()
                        .contains("stale recovery output")
                );
                assert_eq!(fs::read(&stale).unwrap(), b"existing recovery output");
                fs::remove_file(stale).unwrap();
            }
            run(&dir, &[]).unwrap();
            crate::continuation::run(&dir).unwrap();
            let session = SessionStore::load(&dir).unwrap();
            assert_eq!(session.record().state, WorkflowState::ReadyForTranscription);
            let cutoff = session.record().files.journal_cutoff.unwrap();
            assert_eq!((cutoff.packet_bytes, cutoff.events), (end, 2));
            let manifest =
                crate::transcription::validate_session_artifacts(&dir, session.record()).unwrap();
            assert_eq!(manifest.reconstruction.unwrap().packet_records, 2);
            assert_eq!(
                manifest.tracks[0].reconstruction.as_ref().unwrap().segments,
                [[4800, 5760]]
            );
            assert_eq!(manifest.tracks[1].state, TrackState::NoDecodableAudio);
            assert_eq!(
                manifest.tracks[1]
                    .reconstruction
                    .as_ref()
                    .unwrap()
                    .invalid_packets,
                1
            );
            assert!(!dir.join("tracks/user-22.flac").exists());
            assert!(!dir.join(PLAYOUT_JOURNAL_FILE_NAME).exists());
            let lease = SessionOperationLease::acquire(&dir).unwrap();
            crate::work_items::run_with_lease(&dir, 750, 20_000, &lease).unwrap();
            let items =
                fs::read_to_string(dir.join(crate::artifacts::WORK_ITEM_MANIFEST_PATH)).unwrap();
            assert_eq!(items.lines().count(), 1);
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&items).unwrap()["discord_user_id"],
                "11"
            );
            assert_eq!(
                fs::read(dir.join(PACKET_JOURNAL_FILE_NAME)).unwrap(),
                packets
            );
            assert_eq!(fs::read(dir.join(EVENT_JOURNAL_FILE_NAME)).unwrap(), events);
            fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn interrupted_recording_recovers_without_a_track_manifest() {
        let directory = fixture("interrupted-no-manifest", &[(11, 100), (22, 200)]);
        let session_path = directory.join("session.json");
        let mut record: serde_json::Value =
            serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
        record["state"] = "recording".into();
        record["stopped_at_unix_millis"] = serde_json::Value::Null;
        fs::write(&session_path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
        fs::remove_file(directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();

        assert!(crate::continuation::run(&directory).is_err());
        assert_eq!(
            SessionStore::load(&directory).unwrap().record().state,
            WorkflowState::Recording
        );
        run(&directory, &[11]).unwrap();
        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks.len(), 2);
        assert_eq!(manifest.tracks[0].state, TrackState::Complete);
        assert_eq!(manifest.tracks[1].state, TrackState::Incomplete);
        assert!(crate::continuation::run(&directory).is_err());
        run(&directory, &[]).unwrap();
        crate::continuation::run(&directory).unwrap();
        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(session.record().state, WorkflowState::ReadyForTranscription);
        assert_eq!(session.record().stopped_at_unix_millis, None);
        assert_eq!(
            session
                .record()
                .failures
                .iter()
                .filter(|f| f.kind == "recording_interrupted")
                .count(),
            1
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovery_discovers_an_omitted_speaker_in_existing_manifest() {
        let directory = fixture("missing-speaker", &[(11, 100), (22, 200)]);
        let path = directory.join(TRACK_MANIFEST_FILE_NAME);
        let mut manifest = TrackManifest::read(&path).unwrap();
        manifest
            .tracks
            .retain(|track| track.discord_user_id == "11");
        manifest.write(&directory).unwrap();

        run(&directory, &[22]).unwrap();
        let manifest = TrackManifest::read(&path).unwrap();
        assert_eq!(manifest.tracks.len(), 2);
        assert_eq!(manifest.tracks[0].state, TrackState::Incomplete);
        assert_eq!(manifest.tracks[1].state, TrackState::Complete);
        assert_eq!(manifest.tracks[1].source_ssrcs, [200]);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn selected_recovery_rebuilds_only_the_named_user_and_still_waits() {
        let directory = fixture("selected", &[(11, 100), (22, 200)]);

        run(&directory, &[11]).unwrap();

        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks[0].discord_user_id, "11");
        assert_eq!(manifest.tracks[0].state, TrackState::Complete);
        assert_eq!(manifest.tracks[0].source_ssrcs, [100]);
        assert!(directory.join("tracks/user-11.flac").is_file());
        assert!(!directory.join("tracks/user-11.flac.part").exists());
        assert_eq!(manifest.tracks[1].discord_user_id, "22");
        assert_eq!(manifest.tracks[1].state, TrackState::Incomplete);
        assert!(directory.join("tracks/user-22.flac.part").is_file());

        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert!(
            session
                .record()
                .checkpoints
                .iter()
                .any(|checkpoint| { checkpoint.stage == format!("{RECOVERY_STARTED_PREFIX}11") })
        );
        assert!(
            session
                .record()
                .checkpoints
                .iter()
                .any(|checkpoint| { checkpoint.stage == format!("{RECOVERY_COMPLETED_PREFIX}11") })
        );
        assert!(session.record().checkpoints.iter().all(|checkpoint| {
            !checkpoint
                .stage
                .starts_with(POST_DISCONNECT_TAIL_RECOVERY_COMPLETED_PREFIX)
        }));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn default_recovery_rebuilds_every_incomplete_user() {
        let directory = fixture("all-incomplete", &[(11, 100), (22, 200)]);

        run(&directory, &[]).unwrap();

        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert!(
            manifest
                .tracks
                .iter()
                .all(|track| track.state == TrackState::Complete)
        );
        assert!(directory.join("tracks/user-11.flac").is_file());
        assert!(directory.join("tracks/user-22.flac").is_file());
        assert_eq!(
            SessionStore::load(&directory).unwrap().record().state,
            WorkflowState::AwaitingOperator
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovered_loss_and_work_activity_use_the_same_bounded_samples() {
        let directory = fixture("oversized-loss", &[(11, 100)]);
        let mut bytes = Vec::new();
        playout::write_file_header(&mut bytes).unwrap();
        for tick in [10, 11] {
            playout::write_record(
                &mut bytes,
                &PlayoutRecord {
                    tick,
                    ssrc: 100,
                    decision: PlayoutDecision::Loss,
                    decoded_samples: 1920,
                    routing: Some(playout::RoutingStamp {
                        elapsed_nanos: tick * 20_000_000,
                        event_position: 1,
                    }),
                },
            )
            .unwrap();
        }
        fs::write(directory.join(PLAYOUT_JOURNAL_FILE_NAME), bytes).unwrap();
        run(&directory, &[]).unwrap();

        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks[0].length_samples, 12 * SAMPLES_PER_TICK);
        let session = SessionStore::load(&directory).unwrap();
        let mut activity_samples = Vec::new();
        recover::replay_activity_session_files(&directory, &session.record().files, |activity| {
            activity_samples.push(activity.decoded_samples);
            Ok(())
        })
        .unwrap();
        assert_eq!(activity_samples, [960, 960]);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovery_merges_replacement_ssrcs_into_one_user_track() {
        let directory = fixture("replacement-ssrc", &[(11, 100)]);
        let mut playout_bytes = Vec::new();
        playout::write_file_header(&mut playout_bytes).unwrap();
        let mut event_bytes = Vec::new();
        for (index, ssrc) in [100, 200].into_iter().enumerate() {
            playout::write_record(
                &mut playout_bytes,
                &PlayoutRecord {
                    tick: 10 + index as u64 * 2,
                    ssrc,
                    decision: PlayoutDecision::Loss,
                    decoded_samples: SAMPLES_PER_TICK as u32,
                    routing: Some(playout::RoutingStamp {
                        elapsed_nanos: (10 + index as u64 * 2) * 20_000_000,
                        event_position: index as u64 + 1,
                    }),
                },
            )
            .unwrap();
            write_event(
                &mut event_bytes,
                &SessionEvent::speaker_mapping(
                    1_000_000 + index as u64,
                    ssrc,
                    Some("11".to_owned()),
                    1,
                ),
            )
            .unwrap();
        }
        fs::write(directory.join(PLAYOUT_JOURNAL_FILE_NAME), playout_bytes).unwrap();
        fs::write(directory.join(EVENT_JOURNAL_FILE_NAME), event_bytes).unwrap();

        run(&directory, &[]).unwrap();

        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks.len(), 1);
        assert_eq!(manifest.tracks[0].source_ssrcs, [100, 200]);
        assert_eq!(manifest.tracks[0].state, TrackState::Complete);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovery_includes_a_legacy_post_disconnect_transport_tail() {
        let directory = fixture("disconnect-tail", &[(11, 100)]);
        write_disconnect_tail_journals(&directory);

        run(&directory, &[]).unwrap();

        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks[0].state, TrackState::Complete);
        assert_eq!(manifest.tracks[0].length_samples, 12 * SAMPLES_PER_TICK);
        let session = SessionStore::load(&directory).unwrap();
        assert!(session.record().checkpoints.iter().any(|checkpoint| {
            checkpoint.stage == format!("{POST_DISCONNECT_TAIL_RECOVERY_COMPLETED_PREFIX}11")
        }));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn healthy_tracks_are_selected_only_when_named_explicitly() {
        let manifest = TrackManifest::new(
            "session-test".to_owned(),
            vec![
                description(11, 100, TrackState::Incomplete),
                description(22, 200, TrackState::Complete),
            ],
        );

        assert_eq!(select_targets(&manifest, &[]).unwrap(), [11]);
        assert_eq!(select_targets(&manifest, &[22]).unwrap(), [22]);
    }

    #[test]
    fn completed_track_requires_an_explicit_user_id_to_rebuild() {
        let directory = fixture("explicit-healthy", &[(11, 100)]);
        run(&directory, &[]).unwrap();
        let first_bytes = fs::read(directory.join("tracks/user-11.flac")).unwrap();

        let error = run(&directory, &[]).unwrap_err();
        assert!(error.to_string().contains("no incomplete routine tracks"));
        assert_eq!(
            fs::read(directory.join("tracks/user-11.flac")).unwrap(),
            first_bytes
        );

        run(&directory, &[11]).unwrap();
        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(
            session
                .record()
                .checkpoints
                .iter()
                .filter(|checkpoint| {
                    checkpoint.stage == format!("{RECOVERY_COMPLETED_PREFIX}11")
                })
                .count(),
            2
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn failed_recovery_records_failure_and_leaves_incomplete_state() {
        let directory = fixture("failure", &[(11, 100)]);
        fs::remove_file(directory.join(PACKET_JOURNAL_FILE_NAME)).unwrap();

        let error = run(&directory, &[]).unwrap_err();

        assert!(error.to_string().contains("routine track recovery"));
        let session = SessionStore::load(&directory).unwrap();
        assert_eq!(session.record().state, WorkflowState::AwaitingOperator);
        assert!(
            session
                .record()
                .failures
                .iter()
                .any(|failure| failure.kind == "track_recovery")
        );
        let manifest = TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(manifest.tracks[0].state, TrackState::Incomplete);
        assert!(!directory.join("tracks/user-11.flac").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn recovery_cannot_publish_while_another_session_operation_owns_the_lease() {
        let directory = fixture("operation-lease", &[(11, 100)]);
        let lease = SessionOperationLease::acquire(&directory).unwrap();
        let session_before = fs::read(directory.join("session.json")).unwrap();
        let manifest_before = fs::read(directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();

        let error = run(&directory, &[]).unwrap_err();

        assert!(
            error
                .to_string()
                .contains("another mutating operation is already active")
        );
        assert_eq!(
            fs::read(directory.join("session.json")).unwrap(),
            session_before
        );
        assert_eq!(
            fs::read(directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap(),
            manifest_before
        );
        assert!(!directory.join("tracks/user-11.flac").exists());
        drop(lease);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn failed_final_publication_sync_rolls_flac_back_to_part() {
        let directory = fixture("publication-sync-rollback", &[(11, 100)]);
        let track_directory = directory.join(TRACK_DIRECTORY_NAME);
        fail_directory_sync_after(&track_directory, 1);

        let error = run(&directory, &[]).unwrap_err();

        assert!(format!("{error:#}").contains("publication was rolled back"));
        assert!(!track_directory.join("user-11.flac").exists());
        assert!(track_directory.join("user-11.flac.part").is_file());
        let durable_manifest =
            TrackManifest::read(&directory.join(TRACK_MANIFEST_FILE_NAME)).unwrap();
        assert_eq!(durable_manifest.tracks[0].state, TrackState::Incomplete);
        assert_eq!(
            SessionStore::load(&directory).unwrap().record().state,
            WorkflowState::AwaitingOperator
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mapping_timeline_bounds_departed_user_and_resolves_late_evidence() {
        let directory = test_directory("mapping-timeline");
        let path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut events = Vec::new();
        write_event(
            &mut events,
            &SessionEvent::speaker_mapping(100_000_000, 500, Some("11".to_owned()), 1),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::user_disconnected(200_000_000, "11".to_owned()),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::unresolved_ssrc_abandoned(
                5_400_000_000,
                500,
                20,
                270,
                11,
                10_560,
                "age_limit".to_owned(),
            ),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::speaker_mapping(5_500_000_000, 500, Some("22".to_owned()), 1),
        )
        .unwrap();
        fs::write(&path, events).unwrap();

        let timeline = MappingTimeline::read(&path).unwrap();

        assert_eq!(timeline.user_at(500, 50_000_000), Some(11));
        assert_eq!(timeline.user_at(500, 299_999_999), Some(11));
        // Once grace expires, frames retained pending the late mapping belong
        // to the replacement user, matching the live pending route.
        assert_eq!(timeline.user_at(500, 300_000_000), Some(22));
        assert_eq!(timeline.user_at(500, 5_600_000_000), Some(22));
        assert!(timeline.unresolved_ssrcs().is_empty());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mapping_timeline_attributes_only_the_bounded_disconnect_tail() {
        let directory = test_directory("bounded-disconnect-tail");
        let path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut events = Vec::new();
        write_event(
            &mut events,
            &SessionEvent::speaker_mapping(
                1_022_637_423,
                8_573,
                Some("220001681423859714".to_owned()),
                1,
            ),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::user_disconnected(11_456_458_886_941, "220001681423859714".to_owned()),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::unresolved_ssrc_abandoned(
                11_461_463_096_571,
                8_573,
                572_771,
                573_021,
                3,
                2_880,
                "age_limit".to_owned(),
            ),
        )
        .unwrap();
        fs::write(&path, events).unwrap();

        let timeline = MappingTimeline::read(&path).unwrap();

        assert_eq!(
            timeline.user_at(8_573, 11_456_463_096_571),
            Some(220001681423859714)
        );
        assert_eq!(
            timeline.user_at(8_573, 11_456_503_096_571),
            Some(220001681423859714)
        );
        assert_eq!(
            timeline.user_at(8_573, 11_456_558_886_940),
            Some(220001681423859714)
        );
        assert_eq!(timeline.user_at(8_573, 11_456_558_886_941), None);
        assert!(timeline.unresolved_ssrcs().is_empty());
        assert_eq!(
            timeline.post_disconnect_tail_recovery_users(),
            &HashSet::from([220001681423859714])
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mapping_timeline_keeps_never_mapped_abandonment_unresolved() {
        let directory = test_directory("never-mapped-abandonment");
        let path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut events = Vec::new();
        write_event(
            &mut events,
            &SessionEvent::unresolved_ssrc_abandoned(
                6_000_000_000,
                500,
                50,
                300,
                1,
                960,
                "age_limit".to_owned(),
            ),
        )
        .unwrap();
        fs::write(&path, events).unwrap();

        let timeline = MappingTimeline::read(&path).unwrap();

        assert_eq!(timeline.user_at(500, 1_000_000_000), None);
        assert_eq!(timeline.unresolved_ssrcs(), &HashSet::from([500]));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn ordered_mapping_uses_event_prefix_and_actual_grace_deadline() {
        let directory = test_directory("ordered-routing");
        let path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut events = Vec::new();
        for event in [
            SessionEvent::speaker_mapping(100_000_000, 500, Some("11".to_owned()), 1),
            SessionEvent::user_disconnected(200_000_000, "11".to_owned()),
            SessionEvent::speaker_mapping(350_000_000, 500, Some("22".to_owned()), 1),
            SessionEvent::speaker_mapping(350_000_000, 500, Some("33".to_owned()), 1),
            SessionEvent::speaker_mapping(400_000_000, 600, Some("44".to_owned()), 1),
            SessionEvent::user_disconnected(500_000_000, "44".to_owned()),
        ] {
            write_event(&mut events, &event).unwrap();
        }
        fs::write(&path, events).unwrap();
        let timeline = MappingTimeline::read_for_session(&path, playout::FORMAT_VERSION).unwrap();
        let owner = |ssrc, elapsed_nanos, event_position| {
            timeline
                .resolve(
                    ssrc,
                    0,
                    Some(playout::RoutingStamp {
                        elapsed_nanos,
                        event_position,
                    }),
                )
                .unwrap()
        };

        assert_eq!(owner(500, 90_000_000, 0), Some(11));
        assert_eq!(owner(500, 350_000_000, 1), Some(11));
        assert_eq!(owner(500, 299_999_999, 2), Some(11));
        assert_eq!(owner(500, 300_000_000, 2), Some(22));
        assert_eq!(owner(500, 350_000_000, 3), Some(22));
        assert_eq!(owner(500, 350_000_000, 4), Some(33));
        assert_eq!(owner(600, 599_999_999, 6), Some(44));
        assert_eq!(owner(600, 600_000_000, 6), None);
        assert_eq!(owner(700, 350_000_000, 4), None);
        assert!(timeline.resolve(500, 0, None).is_err());
        assert!(
            timeline
                .resolve(
                    500,
                    0,
                    Some(playout::RoutingStamp {
                        elapsed_nanos: 0,
                        event_position: 7,
                    })
                )
                .is_err()
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn mapping_timeline_new_mapping_closes_retired_owner_immediately() {
        let directory = test_directory("disconnect-remapping");
        let path = directory.join(EVENT_JOURNAL_FILE_NAME);
        let mut events = Vec::new();
        write_event(
            &mut events,
            &SessionEvent::speaker_mapping(100_000_000, 500, Some("11".to_owned()), 1),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::user_disconnected(1_000_000_000, "11".to_owned()),
        )
        .unwrap();
        write_event(
            &mut events,
            &SessionEvent::speaker_mapping(1_050_000_000, 500, Some("22".to_owned()), 1),
        )
        .unwrap();
        fs::write(&path, events).unwrap();

        let timeline = MappingTimeline::read(&path).unwrap();

        assert_eq!(timeline.user_at(500, 1_049_999_999), Some(11));
        assert_eq!(timeline.user_at(500, 1_050_000_000), Some(22));
        assert_eq!(timeline.user_at(500, 1_200_000_000), Some(22));
        fs::remove_dir_all(directory).unwrap();
    }

    fn write_disconnect_tail_journals(directory: &Path) {
        // Historical tail handling must exercise a genuine format-2 journal.
        let session_path = directory.join("session.json");
        let mut session: serde_json::Value =
            serde_json::from_slice(&fs::read(&session_path).unwrap()).unwrap();
        session["files"]["playout"]["format"] = playout::PREVIOUS_FORMAT_VERSION.into();
        fs::write(&session_path, serde_json::to_vec_pretty(&session).unwrap()).unwrap();
        let mut playout_bytes = Vec::new();
        playout::write_file_header(&mut playout_bytes).unwrap();
        playout_bytes[8..10].copy_from_slice(&playout::PREVIOUS_FORMAT_VERSION.to_le_bytes());
        for tick in [10, 11] {
            playout::write_format_two_record(
                &mut playout_bytes,
                &PlayoutRecord {
                    tick,
                    ssrc: 100,
                    decision: PlayoutDecision::Loss,
                    decoded_samples: SAMPLES_PER_TICK as u32,
                    routing: None,
                },
            )
            .unwrap();
        }
        fs::write(directory.join(PLAYOUT_JOURNAL_FILE_NAME), playout_bytes).unwrap();

        let mut event_bytes = Vec::new();
        write_event(
            &mut event_bytes,
            &SessionEvent::speaker_mapping(1_000_000, 100, Some("11".to_owned()), 1),
        )
        .unwrap();
        write_event(
            &mut event_bytes,
            &SessionEvent::user_disconnected(205_000_000, "11".to_owned()),
        )
        .unwrap();
        write_event(
            &mut event_bytes,
            &SessionEvent::unresolved_ssrc_abandoned(
                5_220_000_000,
                100,
                11,
                261,
                1,
                SAMPLES_PER_TICK,
                "age_limit".to_owned(),
            ),
        )
        .unwrap();
        fs::write(directory.join(EVENT_JOURNAL_FILE_NAME), event_bytes).unwrap();
    }

    fn fixture(label: &str, users: &[(u64, u32)]) -> PathBuf {
        let directory = test_directory(label);
        fs::create_dir(directory.join(TRACK_DIRECTORY_NAME)).unwrap();
        let participants = ParticipantContext::empty_for_test();
        SessionStore::create(
            &directory,
            NewSession {
                session_id: directory.file_name().unwrap().to_str().unwrap(),
                started_at_unix_millis: 1_000,
                configuration_version: 1,
                guild_id: "123",
                channel_id: "456",
                participants: &participants,
            },
        )
        .unwrap();
        // These tests exercise the historical playout-derived recovery path.
        crate::session::make_legacy_recording_for_test(&directory);
        let mut session = SessionStore::load(&directory).unwrap();
        session
            .transition(WorkflowState::RecordedIncomplete, 2_000)
            .unwrap();
        session
            .transition(WorkflowState::AwaitingOperator, 2_001)
            .unwrap();

        let mut packet_bytes = Vec::new();
        journal::write_legacy_file_header(&mut packet_bytes).unwrap();
        fs::write(directory.join(PACKET_JOURNAL_FILE_NAME), packet_bytes).unwrap();

        let mut playout_bytes = Vec::new();
        playout::write_file_header(&mut playout_bytes).unwrap();
        let mut event_bytes = Vec::new();
        for (index, (user_id, ssrc)) in users.iter().enumerate() {
            playout::write_record(
                &mut playout_bytes,
                &PlayoutRecord {
                    tick: 10 + index as u64,
                    ssrc: *ssrc,
                    decision: PlayoutDecision::Loss,
                    decoded_samples: SAMPLES_PER_TICK as u32,
                    routing: Some(playout::RoutingStamp {
                        elapsed_nanos: (10 + index as u64) * 20_000_000,
                        event_position: index as u64 + 1,
                    }),
                },
            )
            .unwrap();
            write_event(
                &mut event_bytes,
                &SessionEvent::speaker_mapping(
                    1_000_000 + index as u64,
                    *ssrc,
                    Some(user_id.to_string()),
                    1,
                ),
            )
            .unwrap();
            fs::write(
                directory.join(format!("tracks/user-{user_id}.flac.part")),
                b"old incomplete track",
            )
            .unwrap();
        }
        fs::write(directory.join(PLAYOUT_JOURNAL_FILE_NAME), playout_bytes).unwrap();
        fs::write(directory.join(EVENT_JOURNAL_FILE_NAME), event_bytes).unwrap();

        let manifest = TrackManifest::new(
            directory.file_name().unwrap().to_str().unwrap().to_owned(),
            users
                .iter()
                .map(|(user_id, ssrc)| description(*user_id, *ssrc, TrackState::Incomplete))
                .collect(),
        );
        manifest.write(&directory).unwrap();
        assert!(directory.join(PARTICIPANT_SNAPSHOT_FILE_NAME).is_file());
        directory
    }

    fn description(user_id: u64, ssrc: u32, state: TrackState) -> TrackDescription {
        TrackDescription::new(
            user_id,
            format!("User {user_id}"),
            "player".to_owned(),
            None,
            match state {
                TrackState::NoDecodableAudio => String::new(),
                TrackState::Complete => format!("tracks/user-{user_id}.flac"),
                TrackState::Incomplete => format!("tracks/user-{user_id}.flac.part"),
            },
            state,
            0,
            vec![ssrc],
            (state == TrackState::Incomplete).then(|| "encoder_error".to_owned()),
        )
    }

    fn test_directory(label: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "echoscribe-routine-recovery-{label}-{}-{}",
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
