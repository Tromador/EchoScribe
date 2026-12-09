//! EchoScribe command-line entry point and Discord lifecycle orchestration.
//!
//! Serenity owns gateway identity events, Songbird owns voice reception, and
//! both feed the capture boundary. Recovery and inspection avoid the live
//! Discord path entirely.

mod alignment;
mod artifacts;
mod capture;
mod config;
mod continuation;
mod diagnostics;
mod flac_tracks;
mod identity;
mod inspect;
mod journal;
mod live_flac;
mod operation_lease;
mod orchestration;
mod packet_repair;
mod participant_policy;
mod participants;
mod playout;
mod reconstruction;
mod recover;
mod retranscription;
mod routine_recovery;
mod session;
mod stage;
mod telemetry;
mod track_manifest;
mod transcription;
mod verify_tracks;
mod work_items;

use std::{
    collections::HashSet,
    env,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use anyhow::{Context as AnyhowContext, Result, bail};
use capture::{CaptureDrain, RecordingOutcome};
use config::Config;
use serenity::{
    Client, async_trait,
    client::{Context, EventHandler},
    model::gateway::{GatewayIntents, Ready},
    model::guild::{Guild, Member},
    model::id::{ChannelId, GuildId},
    model::voice::VoiceState,
};
use songbird::{
    Config as SongbirdConfig, SerenityInit, Songbird,
    driver::{Channels, DecodeConfig, DecodeMode, SampleRate},
};
use telemetry::VoiceTelemetry;
use tokio::sync::watch;

type RecordingFailure = (&'static str, String);

#[derive(Default)]
struct VoiceMembership {
    bot_id: Option<u64>,
    reached_target: bool,
    stopping: bool,
}

impl VoiceMembership {
    fn observe(&mut self, user_id: u64, in_target: bool) -> Option<bool> {
        if self.bot_id != Some(user_id) {
            return None;
        }
        if self.stopping {
            return Some(false);
        }
        if in_target {
            self.reached_target = true;
            return Some(false);
        }
        Some(self.reached_target)
    }
}

/// Owns the first terminal voice-membership fault and the recording cutoff.
struct RecordingControl {
    membership: Mutex<VoiceMembership>,
    ready: watch::Sender<bool>,
    fault: watch::Sender<Option<RecordingFailure>>,
    telemetry: Arc<VoiceTelemetry>,
}

impl RecordingControl {
    fn new(telemetry: Arc<VoiceTelemetry>) -> Self {
        Self {
            membership: Mutex::new(VoiceMembership::default()),
            ready: watch::channel(false).0,
            fault: watch::channel(None).0,
            telemetry,
        }
    }

    fn ready(&self, bot_id: u64) {
        let mut membership = self.membership.lock().unwrap_or_else(|p| p.into_inner());
        if !membership.stopping {
            membership.bot_id = Some(bot_id);
            self.ready.send_replace(true);
        }
    }

    fn joined(&self) {
        let mut membership = self.membership.lock().unwrap_or_else(|p| p.into_inner());
        if !membership.stopping {
            membership.reached_target = true;
        }
    }

    fn observe_bot_state(
        &self,
        user_id: u64,
        channel: Option<ChannelId>,
        target: ChannelId,
    ) -> bool {
        let mut membership = self.membership.lock().unwrap_or_else(|p| p.into_inner());
        match membership.observe(user_id, channel == Some(target)) {
            None => false,
            Some(false) => true,
            Some(true) => {
                membership.stopping = true;
                self.telemetry.stop_accepting();
                let message = match channel {
                    Some(channel) => {
                        format!("recording bot moved from configured channel {target} to {channel}")
                    }
                    None => format!("recording bot disconnected from configured channel {target}"),
                };
                self.fault.send_replace(Some(("voice_membership", message)));
                true
            }
        }
    }

    async fn wait_ready(&self) {
        let mut ready = self.ready.subscribe();
        ready
            .wait_for(|ready| *ready)
            .await
            .expect("recording control owns sender");
    }

    async fn wait_fault(&self) -> RecordingFailure {
        let mut fault = self.fault.subscribe();
        let value = fault
            .wait_for(Option::is_some)
            .await
            .expect("recording control owns sender");
        value.as_ref().expect("fault predicate checked").clone()
    }

    fn stop(&self) -> Option<RecordingFailure> {
        let mut membership = self.membership.lock().unwrap_or_else(|p| p.into_inner());
        membership.stopping = true;
        self.telemetry.stop_accepting();
        self.fault.borrow().clone()
    }
}

/// Serenity gateway handler for identity and voice-channel membership evidence.
struct Handler {
    control: Arc<RecordingControl>,
    telemetry: Arc<VoiceTelemetry>,
    guild_id: GuildId,
    channel_id: ChannelId,
    voice_users: Mutex<HashSet<u64>>,
}

#[derive(Debug)]
/// Parsed top-level operation. Only normal and recording-only modes construct
/// a Discord client.
enum Command {
    Normal {
        config_path: PathBuf,
    },
    RecordOnly {
        config_path: PathBuf,
    },
    Inspect {
        session_directory: PathBuf,
    },
    Recover {
        session_directory: PathBuf,
        user_ids: Vec<u64>,
    },
    RecoverWav {
        session_directory: PathBuf,
    },
    Reconstruct {
        session_directory: PathBuf,
        clock: Option<reconstruction::ArrivalClock>,
    },
    Continue {
        session_directory: PathBuf,
        config_path: Option<PathBuf>,
    },
    BuildWorkItems {
        session_directory: PathBuf,
        config_path: PathBuf,
    },
    Transcribe {
        session_directory: PathBuf,
        config_path: PathBuf,
    },
    Retranscribe {
        session_directory: PathBuf,
        config_path: PathBuf,
    },
    SetTranscriptionPolicy {
        session_directory: PathBuf,
        discord_user_id: u64,
        transcribe: bool,
    },
    RebuildTranscript {
        session_directory: PathBuf,
    },
    Export {
        session_directory: PathBuf,
    },
    Verify {
        session_directory: PathBuf,
    },
}

#[async_trait]
impl EventHandler for Handler {
    async fn ready(&self, _context: Context, ready: Ready) {
        println!(
            "Connected to Discord as {} (user {}).",
            ready.user.name, ready.user.id
        );

        // The main recording task owns the join future, so shutdown can cancel
        // an in-progress join before removing the call. Repeated Ready events
        // do not start another join.
        self.control.ready(ready.user.id.get());
    }

    async fn voice_state_update(
        &self,
        _context: Context,
        old: Option<VoiceState>,
        new: VoiceState,
    ) {
        let belongs_to_configured_guild = new.guild_id == Some(self.guild_id)
            || old
                .as_ref()
                .is_some_and(|state| state.guild_id == Some(self.guild_id));
        if !belongs_to_configured_guild {
            return;
        }

        if self
            .control
            .observe_bot_state(new.user_id.get(), new.channel_id, self.channel_id)
        {
            return;
        }
        let member = new
            .member
            .as_ref()
            .or_else(|| old.as_ref().and_then(|state| state.member.as_ref()));
        if member.is_some_and(|member| member.user.bot) {
            return;
        }

        if new.channel_id != Some(self.channel_id) {
            // Serenity does not reliably provide `old` voice state, so the
            // locally observed membership set supplies departure evidence.
            let was_present = self
                .voice_users
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&new.user_id.get());
            if was_present {
                self.telemetry.observe_user_disconnected(new.user_id.get());
            }
            return;
        }

        self.voice_users
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(new.user_id.get());
        let Some(member) = new.member.as_ref() else {
            return;
        };
        self.observe_member_identity(member);
    }

    async fn guild_create(&self, _context: Context, guild: Guild, _is_new: Option<bool>) {
        if guild.id != self.guild_id {
            return;
        }
        // Seed identities for users already seated before the bot connected;
        // gateway state is sufficient and avoids an HTTP member lookup.
        let mut current_users = HashSet::new();
        for voice_state in guild
            .voice_states
            .values()
            .filter(|state| state.channel_id == Some(self.channel_id))
        {
            let Some(member) = guild.members.get(&voice_state.user_id) else {
                continue;
            };
            if member.user.bot {
                continue;
            }
            current_users.insert(voice_state.user_id.get());
            self.observe_member_identity(member);
        }

        let departed_users = {
            let mut observed_users = self
                .voice_users
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let departed = observed_users
                .difference(&current_users)
                .copied()
                .collect::<Vec<_>>();
            *observed_users = current_users;
            departed
        };
        for user_id in departed_users {
            self.telemetry.observe_user_disconnected(user_id);
        }
    }
}

impl Handler {
    fn observe_member_identity(&self, member: &Member) {
        if member.user.bot {
            return;
        }
        self.telemetry.observe_user_identity(
            member.user.id.get(),
            member.nick.clone(),
            member.user.global_name.clone(),
            member.user.name.clone(),
        );
    }
}

async fn build_client(
    config: &Config,
    telemetry: Arc<VoiceTelemetry>,
    control: Arc<RecordingControl>,
) -> Result<(Client, Arc<Songbird>), serenity::Error> {
    // Voice-state intent supplies the required member identity evidence without
    // privileged message or content intents.
    let intents = GatewayIntents::GUILDS | GatewayIntents::GUILD_VOICE_STATES;
    let voice_config = SongbirdConfig::default().decode_mode(DecodeMode::Decode(
        DecodeConfig::new(Channels::Mono, SampleRate::Hz48000),
    ));
    let voice_manager = Songbird::serenity_from_config(voice_config);

    let client = Client::builder(config.token(), intents)
        .event_handler(Handler {
            control,
            telemetry,
            guild_id: config.guild_id,
            channel_id: config.channel_id,
            voice_users: Mutex::new(HashSet::new()),
        })
        .register_songbird_with(Arc::clone(&voice_manager))
        .await?;

    Ok((client, voice_manager))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (config_path, one_stop) = match parse_command()? {
        Command::Normal { config_path } => (config_path, true),
        Command::RecordOnly { config_path } => (config_path, false),
        Command::Inspect { session_directory } => {
            return inspect::run(&session_directory);
        }
        Command::Recover {
            session_directory,
            user_ids,
        } => {
            return routine_recovery::run(&session_directory, &user_ids);
        }
        Command::RecoverWav { session_directory } => {
            return recover::recover_wav(&session_directory);
        }
        Command::Reconstruct {
            session_directory,
            clock,
        } => {
            return packet_repair::run(&session_directory, clock);
        }
        Command::Continue {
            session_directory,
            config_path,
        } => {
            return match config_path {
                Some(config_path) => {
                    orchestration::continue_stage_aware(&session_directory, &config_path)
                }
                None => continuation::run(&session_directory),
            };
        }
        Command::BuildWorkItems {
            session_directory,
            config_path,
        } => {
            return work_items::run(&session_directory, &config_path);
        }
        Command::Transcribe {
            session_directory,
            config_path,
        } => {
            return transcription::run(&session_directory, &config_path);
        }
        Command::Retranscribe {
            session_directory,
            config_path,
        } => {
            return retranscription::run(&session_directory, &config_path);
        }
        Command::SetTranscriptionPolicy {
            session_directory,
            discord_user_id,
            transcribe,
        } => {
            return participant_policy::run(&session_directory, discord_user_id, transcribe);
        }
        Command::RebuildTranscript { session_directory } => {
            return transcription::rebuild_transcript(&session_directory);
        }
        Command::Export { session_directory } => {
            return recover::export(&session_directory);
        }
        Command::Verify { session_directory } => {
            return verify_tracks::run(&session_directory);
        }
    };

    let config = Config::load(&config_path)?;

    println!(
        "EchoScribe configured for guild {} and voice channel {}.",
        config.guild_id, config.channel_id
    );
    println!(
        "Recordings will be written to {}.",
        config.recording.output_directory.display()
    );

    let (capture_sender, capture_drain) = capture::start(
        &config.recording.output_directory,
        &config.guild_id.to_string(),
        &config.channel_id.to_string(),
        config.configuration_version,
        &config.participants,
        config.recording.diagnostic_wav,
    )
    .context("failed to create the capture session")?;
    println!(
        "Capture session: {}.",
        capture_drain.session_directory().display()
    );
    let session_directory = capture_drain.session_directory().to_path_buf();
    let telemetry = Arc::new(VoiceTelemetry::new(capture_sender));
    let control = Arc::new(RecordingControl::new(Arc::clone(&telemetry)));
    let (mut client, voice_manager) =
        match build_client(&config, Arc::clone(&telemetry), Arc::clone(&control)).await {
            Ok(client) => client,
            Err(error) => {
                let message = format!("failed to build the Discord client: {error}");
                if let Err(stop_error) = capture_drain
                    .stop_after_failure("discord_client", message)
                    .await
                {
                    eprintln!("recording finalisation also failed: {stop_error}");
                }
                telemetry.report();
                return Err(anyhow::Error::new(error).context("failed to build the Discord client"));
            }
        };
    let shard_manager = client.shard_manager.clone();
    let guild_id = config.guild_id;

    println!("Connecting to Discord; press Ctrl-C to stop.");

    // Every terminal condition converges on one recording cutoff and teardown.
    // The join future is owned by this select and is cancelled before cleanup.
    let (gateway_result, mut recording_failure) = tokio::select! {
        failure = join_voice(&control, &voice_manager, guild_id, config.channel_id) => {
            (Ok(()), Some(failure))
        }
        failure = control.wait_fault() => {
            (Ok(()), Some(failure))
        }
        _ = telemetry.consumer_closed() => {
            // stop_capture will observe and persist the actual consumer error.
            (Ok(()), Some(("capture_terminated", "capture consumer stopped before recording shutdown".to_owned())))
        }
        signal = tokio::signal::ctrl_c() => {
            match signal {
                Ok(()) => {
                    println!("Shutdown requested.");
                    (Ok(()), None)
                }
                Err(error) => {
                    let message = format!("failed to listen for Ctrl-C: {error}");
                    (
                        Err(anyhow::Error::new(error).context(
                            "failed to listen for Ctrl-C",
                        )),
                        Some(("shutdown_signal", message)),
                    )
                }
            }
        }
        result = client.start() => {
            let result = result.context("Discord gateway client stopped with an error");
            let message = match &result {
                Ok(()) => "Discord gateway terminated before an explicit stop".to_owned(),
                Err(error) => error.to_string(),
            };
            (result, Some(("gateway_terminated", message)))
        }
    };

    if let Some(failure) = control.stop() {
        // Preserve a concurrently observed membership fault even if Ctrl-C
        // or another select branch won the race.
        if recording_failure.is_none() {
            recording_failure = Some(failure);
        }
    }
    if voice_manager.get(guild_id).is_some() {
        if let Err(error) = voice_manager.remove(guild_id).await {
            let message = format!("failed to leave the voice channel cleanly: {error}");
            eprintln!("{message}");
            if recording_failure.is_none() {
                recording_failure = Some(("voice_leave", message));
            }
        }
    }
    shard_manager.shutdown_all().await;

    let recording_result = stop_capture(capture_drain, recording_failure).await;
    telemetry.report();

    let recording_outcome = recording_result.context("recording finalisation failed")?;
    require_clean_recording(recording_outcome)?;
    gateway_result?;

    if one_stop {
        orchestration::run_after_recording(&session_directory, &config_path)?;
    }

    println!("EchoScribe stopped.");

    Ok(())
}

/// Returns only on a failed join; a successful join leaves the other
/// recording termination branches active without starting another join.
async fn join_voice(
    control: &RecordingControl,
    voice_manager: &Songbird,
    guild_id: GuildId,
    channel_id: ChannelId,
) -> RecordingFailure {
    control.wait_ready().await;
    let call = voice_manager.get_or_insert(guild_id);
    {
        let mut call = call.lock().await;
        control.telemetry.register(&mut call);
    }
    match voice_manager.join(guild_id, channel_id).await {
        Ok(_) => {
            control.joined();
            println!("Voice connection established for guild {guild_id} and channel {channel_id}.");
            std::future::pending().await
        }
        Err(error) => {
            let message = format!("failed to join guild {guild_id} channel {channel_id}: {error}");
            eprintln!("{message}");
            ("voice_join", message)
        }
    }
}

fn require_clean_recording(recording_outcome: RecordingOutcome) -> Result<()> {
    match recording_outcome {
        RecordingOutcome::ReadyForTranscription => {
            println!("Recording finalised cleanly and is ready for transcription.");
            Ok(())
        }
        RecordingOutcome::AwaitingOperator { incomplete_users } => {
            if incomplete_users.is_empty() {
                bail!(
                    "recording stopped with an integrity fault; session is awaiting operator action"
                );
            }
            bail!(
                "recording stopped with incomplete tracks for Discord users {}; \
                 session is awaiting operator action",
                incomplete_users
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
    }
}

fn parse_command() -> Result<Command> {
    parse_command_args(env::args_os().skip(1))
}

fn parse_command_args(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Command> {
    let Some(first) = args.next() else {
        return Ok(Command::Normal {
            config_path: PathBuf::from("echoscribe.toml"),
        });
    };

    if first == "record" {
        let config_path = args
            .next()
            .map_or_else(|| PathBuf::from("echoscribe.toml"), PathBuf::from);
        require_no_extra_args(&mut args)?;
        return Ok(Command::RecordOnly { config_path });
    }

    if matches!(
        first.to_str(),
        Some(
            "inspect"
                | "recover"
                | "recover-wav"
                | "reconstruct"
                | "continue"
                | "build-work-items"
                | "transcribe"
                | "retranscribe"
                | "set-transcription-policy"
                | "rebuild-transcript"
                | "export"
                | "verify"
        )
    ) {
        let operation = first.to_string_lossy();
        let session_directory = args
            .next()
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("{operation} requires a session directory"))?;
        match first.to_str() {
            Some("recover") => {
                let mut user_ids = args
                    .map(|value| {
                        let display = value.to_string_lossy();
                        display
                            .parse::<u64>()
                            .ok()
                            .filter(|user_id| *user_id != 0)
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "recover user ID {display:?} must be a non-zero unsigned Discord ID"
                                )
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                user_ids.sort_unstable();
                user_ids.dedup();
                Ok(Command::Recover {
                    session_directory,
                    user_ids,
                })
            }
            Some("inspect") => {
                require_no_extra_args(&mut args)?;
                Ok(Command::Inspect { session_directory })
            }
            Some("recover-wav") => {
                require_no_extra_args(&mut args)?;
                Ok(Command::RecoverWav { session_directory })
            }
            Some("reconstruct") => {
                let clock = args
                    .next()
                    .map(|value| reconstruction::ArrivalClock::parse(&value.to_string_lossy()))
                    .transpose()?;
                require_no_extra_args(&mut args)?;
                Ok(Command::Reconstruct {
                    session_directory,
                    clock,
                })
            }
            Some("continue") => {
                let config_path = args.next().map(PathBuf::from);
                require_no_extra_args(&mut args)?;
                Ok(Command::Continue {
                    session_directory,
                    config_path,
                })
            }
            Some("build-work-items") => {
                let config_path = args
                    .next()
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("build-work-items requires a config path"))?;
                require_no_extra_args(&mut args)?;
                Ok(Command::BuildWorkItems {
                    session_directory,
                    config_path,
                })
            }
            Some("transcribe") => {
                let config_path = args
                    .next()
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("transcribe requires a config path"))?;
                require_no_extra_args(&mut args)?;
                Ok(Command::Transcribe {
                    session_directory,
                    config_path,
                })
            }
            Some("retranscribe") => {
                let config_path = args
                    .next()
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("retranscribe requires a config path"))?;
                require_no_extra_args(&mut args)?;
                Ok(Command::Retranscribe {
                    session_directory,
                    config_path,
                })
            }
            Some("set-transcription-policy") => {
                let user_id = args.next().ok_or_else(|| {
                    anyhow::anyhow!("set-transcription-policy requires a Discord user ID")
                })?;
                let user_id_display = user_id.to_string_lossy();
                let discord_user_id = user_id_display
                    .parse::<u64>()
                    .ok()
                    .filter(|value| *value != 0)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "set-transcription-policy Discord user ID {user_id_display:?} must be non-zero"
                        )
                    })?;
                let value = args.next().ok_or_else(|| {
                    anyhow::anyhow!("set-transcription-policy requires true or false")
                })?;
                let transcribe = match value.to_str() {
                    Some("true") => true,
                    Some("false") => false,
                    _ => bail!("set-transcription-policy value must be true or false"),
                };
                require_no_extra_args(&mut args)?;
                Ok(Command::SetTranscriptionPolicy {
                    session_directory,
                    discord_user_id,
                    transcribe,
                })
            }
            Some("rebuild-transcript") => {
                require_no_extra_args(&mut args)?;
                Ok(Command::RebuildTranscript { session_directory })
            }
            Some("export") => {
                require_no_extra_args(&mut args)?;
                Ok(Command::Export { session_directory })
            }
            Some("verify") => {
                require_no_extra_args(&mut args)?;
                Ok(Command::Verify { session_directory })
            }
            _ => unreachable!("command was matched above"),
        }
    } else {
        if let Some(extra) = args.next() {
            bail!("unexpected argument {:?}", extra);
        }
        Ok(Command::Normal {
            config_path: PathBuf::from(first),
        })
    }
}

fn require_no_extra_args(args: &mut impl Iterator<Item = std::ffi::OsString>) -> Result<()> {
    if let Some(extra) = args.next() {
        bail!("unexpected argument {:?}", extra);
    }
    Ok(())
}

async fn stop_capture(
    capture: CaptureDrain,
    failure: Option<(&'static str, String)>,
) -> std::io::Result<RecordingOutcome> {
    match failure {
        Some((kind, message)) => capture.stop_after_failure(kind, message).await,
        None => capture.stop().await,
    }
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsString, path::Path};

    use super::*;

    #[test]
    fn membership_ignores_other_users_and_initial_outside_state() {
        let mut state = VoiceMembership {
            bot_id: Some(123),
            ..Default::default()
        };
        assert_eq!(state.observe(456, true), None);
        assert_eq!(state.observe(123, false), Some(false));
        assert_eq!(state.observe(123, true), Some(false));
        assert_eq!(state.observe(123, false), Some(true));
        state.stopping = true;
        assert_eq!(state.observe(123, false), Some(false));
        assert_eq!(state.observe(123, true), Some(false));
    }

    #[tokio::test]
    async fn observed_bot_departure_stops_acceptance_and_preserves_first_failure() {
        let directory = env::temp_dir().join(format!(
            "echoscribe-membership-cutoff-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let participants = participants::ParticipantContext::empty_for_test();
        let (sender, drain) =
            capture::start(&directory, "123", "456", 1, &participants, false).unwrap();
        let session_directory = drain.session_directory().to_path_buf();
        let telemetry = Arc::new(VoiceTelemetry::new(sender));
        let control = RecordingControl::new(Arc::clone(&telemetry));
        let target = ChannelId::new(456);

        control.ready(789);
        control.wait_ready().await;
        assert!(control.observe_bot_state(789, Some(target), target));
        telemetry.observe_user_identity(11, None, None, "before".to_owned());
        assert!(control.observe_bot_state(789, Some(ChannelId::new(999)), target));
        telemetry.observe_user_identity(22, None, None, "after".to_owned());
        assert!(control.observe_bot_state(789, None, target));

        let fault = control.wait_fault().await;
        assert_eq!(fault.0, "voice_membership");
        assert!(fault.1.contains("999"));
        assert_eq!(control.stop(), Some(fault.clone()));
        let outcome = stop_capture(drain, Some(fault)).await.unwrap();
        assert!(matches!(outcome, RecordingOutcome::AwaitingOperator { .. }));

        let events = std::fs::read_to_string(session_directory.join("events.ndjson")).unwrap();
        assert_eq!(events.lines().count(), 1);
        assert!(events.contains("before"));
        assert!(!events.contains("after"));
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn membership_departure_after_successful_join_is_terminal() {
        let mut state = VoiceMembership {
            bot_id: Some(123),
            reached_target: true,
            ..Default::default()
        };
        assert_eq!(state.observe(123, false), Some(true));
    }

    #[test]
    fn no_arguments_uses_default_config() {
        let command = parse_command_args(Vec::<OsString>::new().into_iter()).unwrap();
        let Command::Normal { config_path } = command else {
            panic!("expected normal command");
        };
        assert_eq!(config_path, Path::new("echoscribe.toml"));
    }

    #[test]
    fn recording_fault_refuses_post_recording_pipeline() {
        let error = require_clean_recording(RecordingOutcome::AwaitingOperator {
            incomplete_users: vec![11, 22],
        })
        .unwrap_err();

        assert!(error.to_string().contains("awaiting operator action"));
        assert!(error.to_string().contains("11, 22"));
    }

    #[test]
    fn one_path_argument_selects_normal_config() {
        let command = parse_command_args([OsString::from("other.toml")].into_iter()).unwrap();
        let Command::Normal { config_path } = command else {
            panic!("expected normal command");
        };
        assert_eq!(config_path, Path::new("other.toml"));
    }

    #[test]
    fn record_command_is_explicitly_recording_only() {
        let default = parse_command_args([OsString::from("record")].into_iter()).unwrap();
        let Command::RecordOnly { config_path } = default else {
            panic!("expected recording-only command");
        };
        assert_eq!(config_path, Path::new("echoscribe.toml"));

        let selected = parse_command_args(
            [OsString::from("record"), OsString::from("other.toml")].into_iter(),
        )
        .unwrap();
        let Command::RecordOnly { config_path } = selected else {
            panic!("expected recording-only command");
        };
        assert_eq!(config_path, Path::new("other.toml"));
    }

    #[test]
    fn inspect_argument_selects_session_directory() {
        let command = parse_command_args(
            [
                OsString::from("inspect"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Inspect { session_directory } = command else {
            panic!("expected inspect command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
    }

    #[test]
    fn inspect_requires_exactly_one_session_directory() {
        let missing = parse_command_args([OsString::from("inspect")].into_iter()).unwrap_err();
        assert!(missing.to_string().contains("requires a session directory"));

        let extra = parse_command_args(
            [
                OsString::from("inspect"),
                OsString::from("session"),
                OsString::from("extra"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(extra.to_string().contains("unexpected argument"));
    }

    #[test]
    fn recover_argument_selects_session_directory() {
        let command = parse_command_args(
            [
                OsString::from("recover"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Recover {
            session_directory,
            user_ids,
        } = command
        else {
            panic!("expected recover command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert!(user_ids.is_empty());
    }

    #[test]
    fn recover_accepts_and_normalises_explicit_user_ids() {
        let command = parse_command_args(
            [
                OsString::from("recover"),
                OsString::from("recordings/session-123"),
                OsString::from("22"),
                OsString::from("11"),
                OsString::from("22"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Recover { user_ids, .. } = command else {
            panic!("expected recover command");
        };
        assert_eq!(user_ids, [11, 22]);
    }

    #[test]
    fn diagnostic_recovery_has_an_explicit_wav_command() {
        let command = parse_command_args(
            [
                OsString::from("recover-wav"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::RecoverWav { session_directory } = command else {
            panic!("expected recover-wav command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
    }

    #[test]
    fn continue_selects_one_session_directory() {
        let command = parse_command_args(
            [
                OsString::from("continue"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Continue {
            session_directory,
            config_path,
        } = command
        else {
            panic!("expected continue command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert_eq!(config_path, None);
    }

    #[test]
    fn transcription_continue_selects_session_and_config_paths() {
        let command = parse_command_args(
            [
                OsString::from("continue"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Continue {
            session_directory,
            config_path,
        } = command
        else {
            panic!("expected continue command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert_eq!(config_path.as_deref(), Some(Path::new("echoscribe.toml")));
    }

    #[test]
    fn continue_rejects_more_than_session_and_optional_config() {
        let error = parse_command_args(
            [
                OsString::from("continue"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
                OsString::from("unexpected"),
            ]
            .into_iter(),
        )
        .unwrap_err();

        assert!(error.to_string().contains("unexpected argument"));
    }

    #[test]
    fn build_work_items_selects_session_and_config_paths() {
        let command = parse_command_args(
            [
                OsString::from("build-work-items"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::BuildWorkItems {
            session_directory,
            config_path,
        } = command
        else {
            panic!("expected build-work-items command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert_eq!(config_path, Path::new("echoscribe.toml"));
    }

    #[test]
    fn build_work_items_requires_exactly_two_paths() {
        let missing_session =
            parse_command_args([OsString::from("build-work-items")].into_iter()).unwrap_err();
        assert!(
            missing_session
                .to_string()
                .contains("requires a session directory")
        );

        let missing_config = parse_command_args(
            [
                OsString::from("build-work-items"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(
            missing_config
                .to_string()
                .contains("requires a config path")
        );
    }

    #[test]
    fn transcribe_selects_session_and_config_paths() {
        let command = parse_command_args(
            [
                OsString::from("transcribe"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Transcribe {
            session_directory,
            config_path,
        } = command
        else {
            panic!("expected transcribe command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert_eq!(config_path, Path::new("echoscribe.toml"));
    }

    #[test]
    fn transcribe_requires_exactly_two_paths() {
        let missing_session =
            parse_command_args([OsString::from("transcribe")].into_iter()).unwrap_err();
        assert!(
            missing_session
                .to_string()
                .contains("requires a session directory")
        );

        let missing_config = parse_command_args(
            [
                OsString::from("transcribe"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(
            missing_config
                .to_string()
                .contains("requires a config path")
        );

        let extra = parse_command_args(
            [
                OsString::from("transcribe"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
                OsString::from("extra"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(extra.to_string().contains("unexpected argument"));
    }

    #[test]
    fn retranscribe_selects_session_and_config_paths() {
        let command = parse_command_args(
            [
                OsString::from("retranscribe"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Retranscribe {
            session_directory,
            config_path,
        } = command
        else {
            panic!("expected retranscribe command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
        assert_eq!(config_path, Path::new("echoscribe.toml"));
    }

    #[test]
    fn retranscribe_requires_exactly_two_paths() {
        let missing_session =
            parse_command_args([OsString::from("retranscribe")].into_iter()).unwrap_err();
        assert!(
            missing_session
                .to_string()
                .contains("requires a session directory")
        );
        let missing_config = parse_command_args(
            [
                OsString::from("retranscribe"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(
            missing_config
                .to_string()
                .contains("requires a config path")
        );
        let extra = parse_command_args(
            [
                OsString::from("retranscribe"),
                OsString::from("recordings/session-123"),
                OsString::from("echoscribe.toml"),
                OsString::from("extra"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(extra.to_string().contains("unexpected argument"));
    }

    #[test]
    fn set_transcription_policy_parses_strict_boolean() {
        let command = parse_command_args(
            [
                OsString::from("set-transcription-policy"),
                OsString::from("recordings/session-123"),
                OsString::from("854446496798736405"),
                OsString::from("false"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::SetTranscriptionPolicy {
            discord_user_id,
            transcribe,
            ..
        } = command
        else {
            panic!("expected set-transcription-policy command");
        };
        assert_eq!(discord_user_id, 854446496798736405);
        assert!(!transcribe);

        let invalid = parse_command_args(
            [
                OsString::from("set-transcription-policy"),
                OsString::from("recordings/session-123"),
                OsString::from("854446496798736405"),
                OsString::from("no"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(invalid.to_string().contains("true or false"));
    }

    #[test]
    fn rebuild_transcript_selects_exactly_one_session() {
        let command = parse_command_args(
            [
                OsString::from("rebuild-transcript"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::RebuildTranscript { session_directory } = command else {
            panic!("expected rebuild-transcript command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));

        let extra = parse_command_args(
            [
                OsString::from("rebuild-transcript"),
                OsString::from("recordings/session-123"),
                OsString::from("extra"),
            ]
            .into_iter(),
        )
        .unwrap_err();
        assert!(extra.to_string().contains("unexpected argument"));
    }

    #[test]
    fn export_argument_selects_session_directory() {
        let command = parse_command_args(
            [
                OsString::from("export"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Export { session_directory } = command else {
            panic!("expected export command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
    }

    #[test]
    fn verify_argument_selects_session_directory() {
        let command = parse_command_args(
            [
                OsString::from("verify"),
                OsString::from("recordings/session-123"),
            ]
            .into_iter(),
        )
        .unwrap();
        let Command::Verify { session_directory } = command else {
            panic!("expected verify command");
        };
        assert_eq!(session_directory, Path::new("recordings/session-123"));
    }
}
