//! Human-edited configuration loading and validation.
//!
//! Paths in the main TOML are resolved relative to that file, so invoking the
//! recorder from another working directory does not change their meaning.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serenity::all::{ChannelId, GuildId};

use crate::participants::ParticipantContext;

const SUPPORTED_CONFIG_VERSION: u32 = 2;

// These private `File*` types describe the on-disk schema. The public crate
// types below contain validated and resolved values used by the application.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    version: u32,
    discord: FileDiscordConfig,
    recording: FileRecordingConfig,
    participants: FileParticipantsConfig,
    transcription: FileTranscriptionConfig,
    segmentation: FileSegmentationConfig,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileDiscordConfig {
    token: String,
    guild_id: String,
    channel_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileRecordingConfig {
    output_directory: PathBuf,
    #[serde(default)]
    diagnostic_wav: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileParticipantsConfig {
    file: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileTranscriptionConfig {
    model: String,
    device: String,
    decoding_strategy: String,
    beam_size: u32,
    vocabulary_file: PathBuf,
    resume_rewind_seconds: u64,
    context_score: f64,
    depth_scaling: f64,
    boosting_tree_alpha: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileSegmentationConfig {
    vad_enabled: bool,
    #[serde(default = "default_vad_detectors")]
    vad_detectors: Vec<String>,
    #[serde(default = "default_vad_min_votes")]
    vad_min_votes: usize,
    merge_gap_ms: u64,
}

fn default_vad_detectors() -> Vec<String> {
    vec!["silero".to_owned()]
}

fn default_vad_min_votes() -> usize {
    1
}

#[allow(dead_code)]
/// Validated settings used by the live recording path.
pub(crate) struct RecordingConfig {
    pub(crate) output_directory: PathBuf,
    pub(crate) diagnostic_wav: bool,
}

#[allow(dead_code)]
/// Validated transcription settings retained for later implementation slices.
pub(crate) struct TranscriptionConfig {
    pub(crate) model: String,
    pub(crate) device: String,
    pub(crate) decoding_strategy: String,
    pub(crate) beam_size: u32,
    pub(crate) vocabulary_file: PathBuf,
    pub(crate) resume_rewind_seconds: u64,
    pub(crate) context_score: f64,
    pub(crate) depth_scaling: f64,
    pub(crate) boosting_tree_alpha: f64,
}

#[derive(Debug)]
/// Settings needed by the offline Python worker, deliberately detached from
/// Discord and the mutable participant source.
pub(crate) struct OfflineTranscriptionConfig {
    pub(crate) model: String,
    pub(crate) device: String,
    pub(crate) decoding_strategy: String,
    pub(crate) beam_size: u32,
    pub(crate) resume_rewind_seconds: u64,
    pub(crate) context_score: f64,
    pub(crate) depth_scaling: f64,
    pub(crate) boosting_tree_alpha: f64,
    pub(crate) vad_enabled: bool,
    pub(crate) vad_detectors: Vec<String>,
    pub(crate) vad_min_votes: usize,
    pub(crate) hotwords: Vec<String>,
    pub(crate) vocabulary_warning: Option<String>,
}

impl OfflineTranscriptionConfig {
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("failed to read configuration file {}", path.display()))?;
        let file: FileConfig = toml::from_str(&text)
            .with_context(|| format!("failed to parse configuration file {}", path.display()))?;

        if file.version != SUPPORTED_CONFIG_VERSION {
            bail!(
                "unsupported configuration version {}; expected {}",
                file.version,
                SUPPORTED_CONFIG_VERSION
            );
        }
        validate_transcription(&file.transcription)?;
        validate_vad_policy(&file.segmentation)?;

        let vocabulary_path = resolve_path(path, file.transcription.vocabulary_file);
        let (hotwords, vocabulary_warning) = load_vocabulary(&vocabulary_path)?;
        Ok(Self {
            model: file.transcription.model,
            device: file.transcription.device,
            decoding_strategy: file.transcription.decoding_strategy,
            beam_size: file.transcription.beam_size,
            resume_rewind_seconds: file.transcription.resume_rewind_seconds,
            context_score: file.transcription.context_score,
            depth_scaling: file.transcription.depth_scaling,
            boosting_tree_alpha: file.transcription.boosting_tree_alpha,
            vad_enabled: file.segmentation.vad_enabled,
            vad_detectors: file.segmentation.vad_detectors,
            vad_min_votes: file.segmentation.vad_min_votes,
            hotwords,
            vocabulary_warning,
        })
    }
}

#[allow(dead_code)]
/// Segmentation settings are loaded now so the one configuration schema remains
/// stable as post-recording range generation is introduced.
pub(crate) struct SegmentationConfig {
    pub(crate) vad_enabled: bool,
    pub(crate) vad_detectors: Vec<String>,
    pub(crate) vad_min_votes: usize,
    pub(crate) merge_gap_ms: u64,
}

impl SegmentationConfig {
    /// Load the one setting required by offline range generation. This
    /// deliberately avoids participant-file I/O, Discord construction, and
    /// token validation.
    pub(crate) fn load_merge_gap_ms(path: &Path) -> Result<u64> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("failed to read configuration file {}", path.display()))?;
        let file: FileConfig = toml::from_str(&text)
            .with_context(|| format!("failed to parse configuration file {}", path.display()))?;

        if file.version != SUPPORTED_CONFIG_VERSION {
            bail!(
                "unsupported configuration version {}; expected {}",
                file.version,
                SUPPORTED_CONFIG_VERSION
            );
        }
        if file.segmentation.merge_gap_ms == 0 {
            bail!("segmentation.merge_gap_ms must be greater than zero");
        }

        Ok(file.segmentation.merge_gap_ms)
    }
}

#[allow(dead_code)]
/// Fully validated runtime configuration with all local paths resolved.
pub(crate) struct Config {
    pub(crate) configuration_version: u32,
    token: String,
    pub(crate) guild_id: GuildId,
    pub(crate) channel_id: ChannelId,
    pub(crate) recording: RecordingConfig,
    pub(crate) participants: ParticipantContext,
    pub(crate) transcription: TranscriptionConfig,
    pub(crate) segmentation: SegmentationConfig,
}

impl Config {
    /// Load and validate a main TOML configuration plus its participant file.
    pub(crate) fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("failed to read configuration file {}", path.display()))?;

        Self::from_toml(&text, path)
    }

    fn from_toml(text: &str, path: &Path) -> Result<Self> {
        // Rejecting unknown fields catches misspellings rather than silently
        // running with a default the operator did not intend.
        let file: FileConfig = toml::from_str(text)
            .with_context(|| format!("failed to parse configuration file {}", path.display()))?;

        if file.version != SUPPORTED_CONFIG_VERSION {
            bail!(
                "unsupported configuration version {}; expected {}",
                file.version,
                SUPPORTED_CONFIG_VERSION
            );
        }

        if file.discord.token.trim().is_empty() {
            bail!("discord.token must not be empty");
        }

        let guild_id = parse_discord_id("discord.guild_id", &file.discord.guild_id)?;
        let channel_id = parse_discord_id("discord.channel_id", &file.discord.channel_id)?;

        if file.recording.output_directory.as_os_str().is_empty() {
            bail!("recording.output_directory must not be empty");
        }

        validate_transcription(&file.transcription)?;
        validate_vad_policy(&file.segmentation)?;
        if file.participants.file.as_os_str().is_empty() {
            bail!("participants.file must not be empty");
        }
        if file.segmentation.merge_gap_ms == 0 {
            bail!("segmentation.merge_gap_ms must be greater than zero");
        }

        let output_directory = resolve_path(path, file.recording.output_directory);
        let participant_path = resolve_path(path, file.participants.file);
        let vocabulary_file = resolve_path(path, file.transcription.vocabulary_file);
        let participants = ParticipantContext::load(&participant_path)?;

        Ok(Self {
            configuration_version: file.version,
            token: file.discord.token,
            guild_id: GuildId::new(guild_id),
            channel_id: ChannelId::new(channel_id),
            recording: RecordingConfig {
                output_directory,
                diagnostic_wav: file.recording.diagnostic_wav,
            },
            participants,
            transcription: TranscriptionConfig {
                model: file.transcription.model,
                device: file.transcription.device,
                decoding_strategy: file.transcription.decoding_strategy,
                beam_size: file.transcription.beam_size,
                vocabulary_file,
                resume_rewind_seconds: file.transcription.resume_rewind_seconds,
                context_score: file.transcription.context_score,
                depth_scaling: file.transcription.depth_scaling,
                boosting_tree_alpha: file.transcription.boosting_tree_alpha,
            },
            segmentation: SegmentationConfig {
                vad_enabled: file.segmentation.vad_enabled,
                vad_detectors: file.segmentation.vad_detectors,
                vad_min_votes: file.segmentation.vad_min_votes,
                merge_gap_ms: file.segmentation.merge_gap_ms,
            },
        })
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }
}

fn resolve_path(config_path: &Path, value: PathBuf) -> PathBuf {
    if value.is_absolute() {
        value
    } else {
        config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(value)
    }
}

fn load_vocabulary(path: &Path) -> Result<(Vec<String>, Option<String>)> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok((
                Vec::new(),
                Some(format!(
                    "vocabulary file {} is missing; continuing without hotwords",
                    path.display()
                )),
            ));
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("failed to read vocabulary file {}", path.display()));
        }
    };
    let text = String::from_utf8(bytes)
        .with_context(|| format!("vocabulary file {} is not valid UTF-8", path.display()))?;
    let hotwords = text
        .lines()
        .map(str::trim)
        // Only whole trimmed lines are comments. A '#' within a phrase remains
        // part of the hotword rather than creating surprising inline syntax.
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let warning = hotwords.is_empty().then(|| {
        format!(
            "vocabulary file {} contains no vocabulary phrases; continuing without hotwords",
            path.display()
        )
    });
    Ok((hotwords, warning))
}

fn validate_nonempty(field: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} must not be empty");
    }
    Ok(())
}

fn validate_vad_policy(config: &FileSegmentationConfig) -> Result<()> {
    if config.vad_detectors.is_empty() {
        bail!("segmentation.vad_detectors must not be empty");
    }
    for (index, detector) in config.vad_detectors.iter().enumerate() {
        if !matches!(detector.as_str(), "silero" | "marblenet" | "firered") {
            bail!("unknown segmentation.vad_detectors entry: {detector}");
        }
        if config.vad_detectors[..index].contains(detector) {
            bail!("duplicate segmentation.vad_detectors entry: {detector}");
        }
    }
    if config.vad_min_votes == 0 || config.vad_min_votes > config.vad_detectors.len() {
        bail!("segmentation.vad_min_votes must be between one and the detector count");
    }
    Ok(())
}

fn validate_transcription(config: &FileTranscriptionConfig) -> Result<()> {
    validate_nonempty("transcription.model", &config.model)?;
    validate_nonempty("transcription.device", &config.device)?;
    if !matches!(
        config.decoding_strategy.as_str(),
        "malsd_batch" | "greedy_batch"
    ) {
        bail!("transcription.decoding_strategy must be malsd_batch or greedy_batch");
    }
    if config.beam_size == 0 {
        bail!("transcription.beam_size must be greater than zero");
    }
    if config.vocabulary_file.as_os_str().is_empty() {
        bail!("transcription.vocabulary_file must not be empty");
    }
    for (field, value) in [
        ("context_score", config.context_score),
        ("depth_scaling", config.depth_scaling),
        ("boosting_tree_alpha", config.boosting_tree_alpha),
    ] {
        if !value.is_finite() || value < 0.0 {
            bail!("transcription.{field} must be a finite non-negative value");
        }
    }
    Ok(())
}

fn parse_discord_id(field: &str, value: &str) -> Result<u64> {
    let id = value
        .parse::<u64>()
        .with_context(|| format!("{field} must be an unsigned decimal Discord ID"))?;

    if id == 0 {
        bail!("{field} must not be zero");
    }

    Ok(id)
}

#[cfg(test)]
mod tests {
    use std::{
        env, process,
        time::{SystemTime, UNIX_EPOCH},
    };

    use super::*;

    const VALID_CONFIG: &str = r#"
version = 2

[discord]
token = "test-token"
guild_id = "123"
channel_id = "456"

[recording]
output_directory = "recordings"

[participants]
file = "participants.toml"

[transcription]
model = "nvidia/parakeet-tdt-0.6b-v3"
device = "cuda"
decoding_strategy = "malsd_batch"
beam_size = 5
vocabulary_file = "vocabulary.txt"
resume_rewind_seconds = 120
context_score = 1.0
depth_scaling = 2.0
boosting_tree_alpha = 1.0

[segmentation]
vad_enabled = false
merge_gap_ms = 750
"#;

    #[test]
    fn loads_valid_config() {
        let directory = test_directory("valid");
        write_participants(&directory, "version = 1\n");
        let config_path = directory.join("echoscribe.toml");
        let config =
            Config::from_toml(VALID_CONFIG, &config_path).expect("valid configuration should load");

        assert_eq!(config.token(), "test-token");
        assert_eq!(config.guild_id.get(), 123);
        assert_eq!(config.channel_id.get(), 456);
        assert!(!config.recording.diagnostic_wav);
        assert_eq!(config.transcription.resume_rewind_seconds, 120);
        assert_eq!(config.transcription.context_score, 1.0);
        assert_eq!(config.transcription.depth_scaling, 2.0);
        assert_eq!(config.transcription.boosting_tree_alpha, 1.0);
        assert!(!config.segmentation.vad_enabled);
        assert_eq!(config.segmentation.vad_detectors, ["silero"]);
        assert_eq!(config.segmentation.vad_min_votes, 1);
        assert_eq!(config.segmentation.merge_gap_ms, 750);

        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn offline_merge_gap_load_does_not_read_participants_or_validate_discord() {
        let directory = test_directory("offline-segmentation");
        let config_path = directory.join("echoscribe.toml");
        let input = VALID_CONFIG
            .replace(r#"token = "test-token""#, r#"token = """#)
            .replace(r#"guild_id = "123""#, r#"guild_id = "not-a-number""#);
        fs::write(&config_path, input).unwrap();

        let merge_gap_ms = SegmentationConfig::load_merge_gap_ms(&config_path).unwrap();

        assert_eq!(merge_gap_ms, 750);
        assert!(!directory.join("participants.toml").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn offline_transcription_loads_trimmed_vocabulary_without_discord_or_participants() {
        let directory = test_directory("offline-transcription");
        let config_path = directory.join("echoscribe.toml");
        let input = VALID_CONFIG
            .replace(r#"token = "test-token""#, r#"token = """#)
            .replace(r#"guild_id = "123""#, r#"guild_id = "not-a-number""#)
            .replace("vad_enabled = false", "vad_enabled = true");
        fs::write(&config_path, input).unwrap();
        fs::write(
            directory.join("vocabulary.txt"),
            " Emperor Coaltongue \n\nDragon Lance\n",
        )
        .unwrap();

        let config = OfflineTranscriptionConfig::load(&config_path).unwrap();

        assert_eq!(config.model, "nvidia/parakeet-tdt-0.6b-v3");
        assert_eq!(config.resume_rewind_seconds, 120);
        assert_eq!(config.decoding_strategy, "malsd_batch");
        assert_eq!(config.context_score, 1.0);
        assert_eq!(config.depth_scaling, 2.0);
        assert_eq!(config.boosting_tree_alpha, 1.0);
        assert!(config.vad_enabled);
        assert_eq!(config.vad_detectors, ["silero"]);
        assert_eq!(config.vad_min_votes, 1);
        assert_eq!(config.hotwords, ["Emperor Coaltongue", "Dragon Lance"]);
        assert_eq!(config.vocabulary_warning, None);
        assert!(!directory.join("participants.toml").exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn configured_vad_policy_is_loaded_and_validated() {
        let directory = test_directory("vad-policy");
        write_participants(&directory, "version = 1\n");
        let config_path = directory.join("echoscribe.toml");
        let config_text = VALID_CONFIG.replace(
            "vad_enabled = false",
            "vad_enabled = true\nvad_detectors = [\"silero\", \"marblenet\", \"firered\"]\nvad_min_votes = 2",
        );
        fs::write(&config_path, &config_text).unwrap();

        let live = Config::from_toml(&config_text, &config_path).unwrap();
        let offline = OfflineTranscriptionConfig::load(&config_path).unwrap();
        assert_eq!(
            live.segmentation.vad_detectors,
            ["silero", "marblenet", "firered"]
        );
        assert_eq!(live.segmentation.vad_min_votes, 2);
        assert_eq!(offline.vad_detectors, live.segmentation.vad_detectors);
        assert_eq!(offline.vad_min_votes, 2);

        for options in [
            "vad_detectors = []",
            "vad_detectors = [\"unknown\"]",
            "vad_detectors = [\"silero\", \"silero\"]",
            "vad_min_votes = 0",
            "vad_min_votes = 2",
            "vad_min_votes = true",
        ] {
            let invalid = VALID_CONFIG.replace(
                "vad_enabled = false",
                &format!("vad_enabled = false\n{options}"),
            );
            fs::write(&config_path, &invalid).unwrap();
            assert!(
                Config::from_toml(&invalid, &config_path).is_err(),
                "{options}"
            );
            assert!(
                OfflineTranscriptionConfig::load(&config_path).is_err(),
                "{options}"
            );
        }
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn vocabulary_supports_full_line_comments_but_not_inline_comments() {
        let directory = test_directory("vocabulary-comments");
        let config_path = directory.join("echoscribe.toml");
        fs::write(&config_path, VALID_CONFIG).unwrap();
        fs::write(
            directory.join("vocabulary.txt"),
            "# Campaign-specific terms\n  # Indented comments also work\nBaldur's Gate\nAgent #7\n",
        )
        .unwrap();

        let config = OfflineTranscriptionConfig::load(&config_path).unwrap();

        assert_eq!(config.hotwords, ["Baldur's Gate", "Agent #7"]);
        assert_eq!(config.vocabulary_warning, None);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn missing_and_phrase_free_vocabulary_are_warning_only() {
        for (label, contents) in [
            ("missing", None),
            ("empty", Some(" \n\t\n")),
            ("comments-only", Some("# No phrases yet\n  # Still empty\n")),
        ] {
            let directory = test_directory(label);
            let config_path = directory.join("echoscribe.toml");
            fs::write(&config_path, VALID_CONFIG).unwrap();
            if let Some(contents) = contents {
                fs::write(directory.join("vocabulary.txt"), contents).unwrap();
            }

            let config = OfflineTranscriptionConfig::load(&config_path).unwrap();

            assert!(config.hotwords.is_empty());
            assert!(config.vocabulary_warning.is_some());
            fs::remove_dir_all(directory).unwrap();
        }
    }

    #[test]
    fn invalid_utf8_vocabulary_fails_clearly() {
        let directory = test_directory("invalid-vocabulary");
        let config_path = directory.join("echoscribe.toml");
        fs::write(&config_path, VALID_CONFIG).unwrap();
        fs::write(directory.join("vocabulary.txt"), [0xff, 0xfe]).unwrap();

        let error = OfflineTranscriptionConfig::load(&config_path).unwrap_err();

        assert!(format!("{error:#}").contains("not valid UTF-8"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_malformed_guild_id() {
        let directory = test_directory("bad-guild");
        write_participants(&directory, "version = 1\n");
        let input = VALID_CONFIG.replace(r#"guild_id = "123""#, r#"guild_id = "not-a-number""#);
        let error = parse_error(&input, &directory.join("echoscribe.toml"));

        assert!(error.contains("discord.guild_id must be an unsigned decimal Discord ID"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_unsupported_version() {
        let directory = test_directory("bad-version");
        write_participants(&directory, "version = 1\n");
        let input = VALID_CONFIG.replace("version = 2", "version = 1");
        let error = parse_error(&input, &directory.join("echoscribe.toml"));

        assert!(error.contains("unsupported configuration version 1; expected 2"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn resolves_relative_paths_from_config_file() {
        let directory = test_directory("paths");
        write_participants(&directory, "version = 1\n");
        let config_path = directory.join("echoscribe.toml");
        let config =
            Config::from_toml(VALID_CONFIG, &config_path).expect("valid configuration should load");

        assert_eq!(
            config.recording.output_directory,
            directory.join("recordings")
        );
        assert_eq!(
            config.transcription.vocabulary_file,
            directory.join("vocabulary.txt")
        );
        assert_eq!(
            config.participants.source_path,
            directory.join("participants.toml")
        );
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn missing_participant_file_is_an_error() {
        let directory = test_directory("missing-participants");
        let error = parse_error(VALID_CONFIG, &directory.join("echoscribe.toml"));

        assert!(error.contains("failed to read participant context file"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn parses_resume_rewind_seconds() {
        let directory = test_directory("rewind");
        write_participants(&directory, "version = 1\n");
        let input =
            VALID_CONFIG.replace("resume_rewind_seconds = 120", "resume_rewind_seconds = 45");
        let config = Config::from_toml(&input, &directory.join("echoscribe.toml")).unwrap();

        assert_eq!(config.transcription.resume_rewind_seconds, 45);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn loads_explicit_boosting_parameters() {
        let directory = test_directory("boost-parameters");
        write_participants(&directory, "version = 1\n");
        let input = VALID_CONFIG
            .replace("context_score = 1.0", "context_score = 0.5")
            .replace("depth_scaling = 2.0", "depth_scaling = 3.0")
            .replace("boosting_tree_alpha = 1.0", "boosting_tree_alpha = 0.0");
        let config_path = directory.join("echoscribe.toml");
        fs::write(&config_path, &input).unwrap();

        let config = Config::from_toml(&input, &config_path).unwrap();
        let offline = OfflineTranscriptionConfig::load(&config_path).unwrap();
        assert_eq!(config.transcription.context_score, 0.5);
        assert_eq!(config.transcription.depth_scaling, 3.0);
        assert_eq!(config.transcription.boosting_tree_alpha, 0.0);
        assert_eq!(offline.context_score, 0.5);
        assert_eq!(offline.depth_scaling, 3.0);
        assert_eq!(offline.boosting_tree_alpha, 0.0);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_invalid_boosting_parameters_in_both_loaders() {
        let directory = test_directory("boost-invalid");
        write_participants(&directory, "version = 1\n");
        let config_path = directory.join("echoscribe.toml");
        for (field, original) in [
            ("context_score", "1.0"),
            ("depth_scaling", "2.0"),
            ("boosting_tree_alpha", "1.0"),
        ] {
            for value in ["-0.01", "nan", "inf", "-inf"] {
                let input = VALID_CONFIG.replace(
                    &format!("{field} = {original}"),
                    &format!("{field} = {value}"),
                );
                let expected = format!("transcription.{field} must be a finite non-negative value");
                assert!(parse_error(&input, &config_path).contains(&expected));
                fs::write(&config_path, &input).unwrap();
                let error = OfflineTranscriptionConfig::load(&config_path).unwrap_err();
                assert!(format!("{error:#}").contains(&expected));
            }
        }
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rejects_unsupported_decoding_strategy() {
        let directory = test_directory("strategy-invalid");
        write_participants(&directory, "version = 1\n");
        let input = VALID_CONFIG.replace("malsd_batch", "beam");
        let config_path = directory.join("echoscribe.toml");
        assert!(parse_error(&input, &config_path).contains("transcription.decoding_strategy"));
        fs::write(&config_path, &input).unwrap();
        let error = OfflineTranscriptionConfig::load(&config_path).unwrap_err();
        assert!(format!("{error:#}").contains("transcription.decoding_strategy"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn diagnostic_wav_defaults_to_false() {
        let directory = test_directory("wav-default");
        write_participants(&directory, "version = 1\n");
        let config = Config::from_toml(VALID_CONFIG, &directory.join("echoscribe.toml")).unwrap();

        assert!(!config.recording.diagnostic_wav);
        fs::remove_dir_all(directory).unwrap();
    }

    fn parse_error(input: &str, path: &Path) -> String {
        match Config::from_toml(input, path) {
            Ok(_) => panic!("configuration unexpectedly parsed successfully"),
            Err(error) => format!("{error:#}"),
        }
    }

    fn test_directory(label: &str) -> PathBuf {
        let directory = env::temp_dir().join(format!(
            "echoscribe-config-{label}-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&directory).unwrap();
        directory
    }

    fn write_participants(directory: &Path, contents: &str) {
        fs::write(directory.join("participants.toml"), contents).unwrap();
    }
}
