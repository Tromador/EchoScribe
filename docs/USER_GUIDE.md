# EchoScribe User Guide

EchoScribe records conversations from a Discord voice channel and produces
per-participant audio, a structured transcript, and a readable plain-text
transcript. It works for tabletop role-playing, meetings, lectures, symposia,
interviews, and other spoken sessions.

This guide describes the current application as an operator uses it. It is
standalone documentation: it does not depend on the project specification,
architecture record, or implementation history.

## 1. What EchoScribe does

For normal use, one command performs the complete workflow:

```text
join the configured Discord voice channel
    -> record until Ctrl-C
    -> finalise one aligned FLAC track per Discord user
    -> build chronological transcription work items
    -> run Parakeet locally
    -> publish structured and plain-text transcripts
```

EchoScribe retains every received voice packet and the identity evidence
needed to attribute it. Each per-user FLAC is reconstructed from those packets,
so audio that Discord delivered is kept even if real-time playout would have
skipped it. If a derived FLAC track is damaged, it can be regenerated from the
same packets without asking Discord to provide the session again.

Known failures stop at a safe boundary. Recovery and continuation are explicit
operator actions; EchoScribe does not respond to a fault by automatically
applying more load or silently skipping data.

## 2. Current scope

The current application provides:

- Discord voice capture through Serenity and Songbird;
- durable recording journals;
- per-user FLAC tracks reconstructed from the packet journal during recording,
  aligned on one session timeline;
- deterministic track recovery and repair from the journals;
- chronological Parakeet transcription;
- resumable transcription with durable progress;
- complete, atomic retranscription of a finished session;
- per-participant transcription exclusion without suppressing recording;
- offline replay of selected transcription ranges for diagnosis;
- JSONL structured results and a readable text transcript.

It does not currently provide live transcription, relevance filtering,
automated report or minutes generation, live facilitation assistance, a
graphical interface, or cloud transcription.

## 3. Requirements

### 3.1 Discord

You need a Discord bot which can see and connect to the chosen voice channel.
The configuration requires:

- the bot token;
- the guild (server) ID;
- the voice-channel ID.

EchoScribe requests guild and guild-voice-state gateway intents. It does not
request message content.

Discord IDs are decimal numbers, but they are written as quoted strings in the
TOML configuration. Discord's Developer Mode exposes the Copy ID commands used
to obtain them.

### 3.2 Rust

The repository is a Rust 2024-edition Cargo application. Install a current
stable Rust toolchain, including Cargo. Build products are generated beneath
`target/`; no executable is copied into the repository root.

### 3.3 Python and Parakeet

Transcription uses a subordinate Python worker. The pinned GPU environment
has been qualified on WSL Ubuntu 24.04, Python 3.12 and RTX 5090.
Create the repository-root virtual environment and install the requirements:

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

The requirements select PyTorch 2.15.0 with CUDA 13.4, TorchAudio 2.11.1,
NeMo 3.0.0, standalone Silero VAD, FireRedVAD 0.0.2 and its audio-feature
dependencies, SoundFile and the Hugging Face Hub client. MarbleNet uses NeMo.
A compatible NVIDIA driver is required. Native Windows installation is not
currently qualified. CPU operation is not part of the qualified GPU setup.

SoundFile reads each bounded FLAC range; TorchAudio resamples it to 16 kHz.
The same environment runs the optional diagnostic replay helper.

The public NeMo checkpoint is resolved through the Hugging Face cache.
To pre-download only the required model:

```sh
hf download nvidia/parakeet-tdt-0.6b-v3 parakeet-tdt-0.6b-v3.nemo
```

See Appendix A for cache details.

### 3.4 Choosing the Python interpreter

EchoScribe selects the worker interpreter in this order:

1. `ECHOSCRIBE_PYTHON`, when set to a non-empty value;
2. `.venv/Scripts/python.exe` on Windows or `.venv/bin/python` on POSIX;
3. `python` on Windows or `python3` on POSIX.

The root virtual environment and worker script are resolved from the
application repository, independently of the shell's current directory. An
explicitly empty `ECHOSCRIBE_PYTHON` is an error.

## 4. Build and launch

Build the release executable with:

```sh
cargo build --release
```

The result is:

```text
target/release/echoscribe       # POSIX
target/release/echoscribe.exe   # Windows
```

The root launchers are the normal convenient entry points:

```powershell
.\echoscribe.ps1
```

```sh
./echoscribe.sh
```

Both launchers preserve the caller's working directory, forward every argument
unchanged, preserve the application exit status, and invoke the release profile
through Cargo. Cargo rebuilds when the source is newer than the executable.

During development, the equivalent direct command is:

```sh
cargo run --release -- <arguments>
```

Examples in the rest of this guide use the logical executable name
`echoscribe`. Substitute the PowerShell launcher, shell launcher, or generated
binary as appropriate.

## 5. Configuration

Copy the examples before the first run.

POSIX:

```sh
cp echoscribe.example.toml echoscribe.toml
cp participants.example.toml participants.toml
cp vocabulary.example.txt vocabulary.txt
```

Windows PowerShell:

```powershell
Copy-Item echoscribe.example.toml echoscribe.toml
Copy-Item participants.example.toml participants.toml
Copy-Item vocabulary.example.txt vocabulary.txt
```

`echoscribe.toml`, `participants.toml`, and `vocabulary.txt` are ignored by
Git. The examples remain tracked.

### 5.1 Main configuration

The complete version-2 schema is:

```toml
version = 2

[discord]
token = "replace-with-discord-bot-token"
guild_id = "replace-with-discord-guild-id"
channel_id = "replace-with-discord-voice-channel-id"

[recording]
output_directory = "recordings"
diagnostic_wav = false

[participants]
file = "participants.toml"

[transcription]
model = "nvidia/parakeet-tdt-0.6b-v3"
device = "cuda"
decoding_strategy = "malsd_batch"
beam_size = 20
vocabulary_file = "vocabulary.txt"
resume_rewind_seconds = 120
context_score = 1.0
depth_scaling = 2.0
boosting_tree_alpha = 1.0

[segmentation]
vad_enabled = true
vad_detectors = ["silero", "marblenet", "firered"]
vad_min_votes = 2
merge_gap_ms = 750
```

Unknown or misspelt fields are rejected instead of being silently ignored.

| Field | Meaning |
|---|---|
| `version` | Configuration format. The current value is `2`. |
| `discord.token` | Bot token used only by live recording. Keep it private. |
| `discord.guild_id` | Guild containing the voice channel. |
| `discord.channel_id` | Voice channel EchoScribe joins. |
| `recording.output_directory` | Parent directory for new session directories. |
| `recording.diagnostic_wav` | Opt-in SSRC-keyed live WAV diagnostics. Defaults to `false` if omitted. |
| `participants.file` | Operator-maintained participant context TOML. |
| `transcription.model` | Hugging Face repository containing a native NeMo checkpoint named after the repository basename. |
| `transcription.device` | PyTorch device, normally `cuda`. |
| `transcription.decoding_strategy` | `malsd_batch` (qualified) or `greedy_batch`. |
| `transcription.beam_size` | MALSD beam width; must be greater than zero. |
| `transcription.vocabulary_file` | Session-specific phrase list. |
| `transcription.resume_rewind_seconds` | Amount of committed transcription reconsidered after a known worker failure. `0` disables rewind. |
| `transcription.context_score` | Score per phrase-tree transition. |
| `transcription.depth_scaling` | Scaling factor for phrase-tree depth. |
| `transcription.boosting_tree_alpha` | Phrase-tree weight; zero disables boosting. |
| `segmentation.vad_enabled` | When true, the configured VAD policy gates complete work-item ranges before Parakeet. When false, every work item is decoded. |
| `segmentation.vad_detectors` | Nonempty list of distinct detector names: `silero`, `marblenet`, `firered`. Defaults to `["silero"]` if omitted. |
| `segmentation.vad_min_votes` | Minimum number of positive detector votes required for admission, from 1 to the number of selected detectors. Defaults to 1 if omitted. |
| `segmentation.merge_gap_ms` | Silence between one user's reconstructed speech no larger than this is merged into one work item. Must be greater than zero. |

`output_directory`, the participant file, and the vocabulary file are resolved
relative to the directory containing the named main configuration—not relative
to the shell's working directory.

The current `merge_gap_ms = 750` is provisional tuning rather than an
architectural promise.

The three phrase-boosting parameters must be finite and non-negative.
The example values are the starting settings qualified on Zen. Model language
recognition is automatic and inference uses FP32. When upgrading from schema
version 1, replace the transcription settings and change the top-level version
to 2. Keep unrelated settings and the participant snapshot schema unchanged.

Offline work-item and transcription commands still require a structurally
complete main TOML file. They load only the settings needed for their stage and
do not connect to Discord. They also use the immutable participant snapshot
inside the session rather than rereading the mutable participant source.

### 5.2 Participant context

The participant file adds descriptive context keyed by Discord user ID:

```toml
version = 2
transcript_name_source = "discord"

[participants."881203221593464864"]
name = "Stefan"
role = "speaker"

[participants."123456789012345678"]
role = "chair"
transcribe = false
```

EchoScribe obtains the server display name, global display name, and username
from Discord. This observed identity is retained as provenance. The participant
file supplies:

- optional `name`, which may be a real name, character name, professional name,
  or any other useful alternative to the Discord handle;
- optional `role`, accepting any non-empty single-line text and defaulting to
  `participant`;
- optional `transcribe`, defaulting to `true`.

The top-level `transcript_name_source` selects line attribution. `"discord"`
is the default and uses the observed Discord name. `"name"` uses the configured
`name`, falling back to the Discord name when a participant has no configured
name. The choice does not alter Discord identity evidence.

Empty names or roles, multiline values, and invalid or zero Discord IDs are
rejected.

A participant with `transcribe = false` remains fully recorded in journals,
identity evidence and the routine FLAC track, but is omitted from transcription
work-item generation. This is an operator policy, not a role. A participant who
is absent from the file is recorded and transcribed with default `participant`
context and Discord-name attribution.

At session creation, EchoScribe writes a canonical `participants.toml` snapshot
inside the session directory. Later edits to the configured participant file do
not rewrite old sessions. Canonical snapshots always write the resolved Boolean;
older snapshots without it load as `transcribe = true`. Historical version-1
snapshots retain their original `character`, `player`/`gm`, and Discord-name
semantics; they do not need migration for reading, rebuilding, or
retranscription.

### 5.3 Transcription vocabulary

The vocabulary file gives Parakeet names, places, jargon, scientific
terms, and other specialist phrases which ordinary language modelling may
miss.

- Use UTF-8 text.
- Put one complete word or phrase on each line.
- Leading and trailing whitespace is removed.
- Blank lines are ignored.
- A line whose first non-whitespace character is `#` is a comment.
- Inline comments are not supported; a later `#` is part of the phrase.

A missing, empty, or comment-only file produces a warning and transcription
continues without phrase boosting. Other read errors and invalid UTF-8 stop the stage.

See `vocabulary.example.txt` for a commented example.

## 6. Normal operation

### 6.1 One-stop recording and transcription

From the directory containing `echoscribe.toml`:

```sh
echoscribe
```

Or name a different configuration explicitly:

```sh
echoscribe path/to/session.toml
```

EchoScribe creates a session directory, connects to Discord, and joins the
configured voice channel. Press Ctrl-C once when the session is over.

Normal shutdown then:

1. stops accepting recording callbacks;
2. leaves the voice channel and shuts down the gateway;
3. closes and drains accepted capture records and synchronises the journals;
4. lets the background packet reconstruction finish the journals and
   finalise every routine FLAC (it may have been running a few seconds behind;
   it never skips audio to catch up);
5. publishes `tracks.json` and recording state;
6. builds or reuses the work manifest;
7. runs one Python transcription worker;
8. validates every committed result;
9. publishes the final transcript and marks the session complete.

Voice join failure, an observed unexpected move or removal of the recording
bot, and capture-consumer termination stop recording rather than waiting
indefinitely for Ctrl-C.

If any required recording or transcription integrity check fails, the command
returns non-zero and stops at the durable boundary described in `session.json`.
Do not assume that a `.flac` or transcript-looking file alone proves completion.

### 6.2 Recording only

To record and finalise without immediately transcribing:

```sh
echoscribe record
echoscribe record path/to/session.toml
```

A healthy recording-only session ends in `ready_for_transcription`. Advance it
later with:

```sh
echoscribe continue recordings/session-... echoscribe.toml
```

### 6.3 Choosing a configuration from another directory

The launchers preserve the current directory. Therefore, a no-argument launch
looks for `echoscribe.toml` in the directory from which it was invoked. Pass an
explicit configuration path when running elsewhere.

## 7. Session contents

A complete current session resembles:

```text
recordings/session-.../
├── session.json
├── participants.toml
├── packets.dat
├── playout.dat
├── events.ndjson
├── tracks.json
├── tracks/
│   ├── user-<discord-id>.flac
│   └── ...
└── transcription/
    ├── worker.lock
    ├── work-items.jsonl
    ├── results.jsonl
    └── transcript.txt
```

After supported retranscription, `session.json` instead references one complete
generation under `transcription/retranscriptions/<generation>/`. The manifest,
results and readable transcript in that directory become authoritative together;
the previous complete files are not overwritten during staging.

Optional or failure-related output can include:

```text
tracks/user-<discord-id>.flac.part
diagnostics/ssrc-<ssrc>.wav
recovered/ssrc-<ssrc>.wav
transcript.partial.txt
```

The important roles are:

| Artefact | Role |
|---|---|
| `session.json` | Current workflow authority, artefact references, failures, and checkpoints. |
| `participants.toml` | Immutable session-local participant context. |
| `packets.dat` | Every received, decrypted voice packet: the audio authority. |
| `events.ndjson` | SSRC mapping, identity and disconnect evidence used to attribute packets. |
| `playout.dat` | Songbird's real-time playout decisions, retained as evidence. Only older sessions that have not been reconstructed use it for their audio. |
| `tracks.json` | Current per-user routine-track manifest, including the exact sample ranges of reconstructed speech and how it was reconstructed. |
| `tracks/user-<id>.flac` | Complete session-aligned routine audio for one Discord user. |
| `*.flac.part` | Incomplete track. It must not be treated as healthy merely because it decodes. |
| `work-items.jsonl` | Deterministic chronological transcription plan. |
| `results.jsonl` | Authoritative committed structured transcript. |
| `transcript.partial.txt` | Rebuildable incomplete human-readable view. |
| `transcript.txt` | Final rebuildable human-readable transcript. |
| `worker.lock` | Incidental operating-system coordination file, not evidence that a worker is currently alive. |

Every routine FLAC is mono, 48 kHz, and sourced from 16-bit PCM. Each speaker's
packets are decoded in order. Each continuous stretch of speech is placed at
the time its first packet arrived, on a timeline shared by all speakers.
Missing packets become silence; no audio is invented to fill them.

Older recordings keep their original playout-derived tracks and remain usable
without conversion, unless you explicitly repair them with `reconstruct`.
After a repair, the previous transcription files are kept under
`transcription/superseded/<time>/` for comparison.

Do not delete the journals merely because the FLACs or transcript exist if you
want to retain recording-recovery capability.

## 8. Transcript output

The current format-2 readable transcript begins with a participant roster,
followed by one completed work item per line:

```text
Participants:
- Discord: Tromador | Name: Stefan | Role: attendee

Transcript:
[00:09:26] Tromador: What were you saying? I completely missed it.
```

The roster lists transcribed participants in order of first appearance and
shows the observed Discord name, the configured name (or the Discord name as
fallback), and the role. Participants excluded from transcription have no work
items and therefore do not appear in the roster.

Historical format-1 transcripts remain valid as timestamped lines without a
roster. `rebuild-transcript` preserves the grammar declared by session
authority, so rebuilding format 1 remains line-only. A successful replacement
retranscription publishes format 2 with the roster. When that replacement uses
historical format-1 work items, the old `character` value appears in the
roster's `Name` column without changing Discord-based line attribution.

Lines are ordered by session-relative start time. Overlapping speakers remain
separate lines. The text view omits SSRCs, confidence scores, word-level timing,
and relevance judgements.

The `results.jsonl` path declared by `session.json` is the durable transcript
authority. Each result
retains work-item identity, sequence, Discord user, speaker metadata, timing,
source range, text, and completion status. If text and JSONL disagree after a
crash, EchoScribe rebuilds the text from the validated JSONL prefix.

The master transcript includes formal contributions, side discussions, jokes,
social chatter, and anything else captured. Relevance filtering belongs to a
later downstream process.

### 8.1 Recognition errors

Parakeet is a probabilistic speech-recognition model. Marginal, ambiguous,
noisy or very short audio can produce incorrect or empty text. Native phrase
boosting biases token scores towards configured vocabulary but does not
guarantee correct names or forbid other words.

EchoScribe does not blacklist stock phrases or automatically rewrite uncertain
hypotheses. The source recordings are retained for review, diagnostic replay
and retranscription. Recognition errors do not by themselves establish a
recording-integrity fault.

## 9. Workflow states

`session.json` records one of these states:

| State | Meaning |
|---|---|
| `recording` | Live capture was started and has not published final recording disposition. |
| `recorded_clean` | Track finalisation completed; the later ready-state publication is still pending. |
| `recorded_incomplete` | Recording stopped with incomplete routine output. |
| `awaiting_operator` | A known fault or explicit recovery boundary requires operator action. |
| `ready_for_transcription` | Recording artefacts are healthy enough for work-item generation/transcription. |
| `transcribing` | Result authority is published; a worker may be active or eligible for controlled restart. |
| `transcription_failed` | Worker failure evidence is durable, but the second transition to operator state did not complete. |
| `complete` | Every work item has a matching result and the final transcript was published. |

Use the state and failure records together. Historical failure entries remain
as evidence after successful recovery; their continued presence does not by
itself mean that the fault remains unresolved.

## 10. Command reference

### 10.1 `echoscribe [config]`

Runs the normal one-stop workflow. With no argument, the configuration is
`echoscribe.toml` in the current directory.

### 10.2 `echoscribe record [config]`

Runs live recording and finalisation only. It never builds work items or starts
Python.

### 10.3 `echoscribe inspect <session>`

Reads session metadata and the packet, playout, and event journals without
modifying them. It reports journal tails, packet continuity, playout losses,
identity mappings, disconnects, and unresolved SSRC abandonments.

Inspection recognises supported legacy format-2 sessions as well as current
workflow formats. A clean inspection means the checks it performed passed; it
does not independently certify every derived FLAC or transcription artefact.

### 10.4 `echoscribe verify <session>`

Fully decodes every routine track marked complete in `tracks.json`, checks the
FLAC PCM MD5, validates its audio format, and compares decoded length with the
manifest. It is read-only and can be expensive for long sessions.

On clean shutdown EchoScribe verifies any track it had to rebuild because
packets arrived too late to append in sender order. Other tracks finish
incrementally. A participant with only undecodable packets appears in
`tracks.json` as `no_decodable_audio`. Other speakers can proceed to
transcription. Loss of the optional `playout.dat` does not block a
packet-derived recording or its transcription.

### 10.5 `echoscribe recover <session> [user-id ...]`

Regenerates routine per-user FLAC from the authoritative journals. Current
sessions rebuild from the packet journal with the same reconstruction used
during recording, reusing the timing settings recorded in `tracks.json`. Older
playout-derived sessions are rebuilt the way they were originally made.

- With no user IDs, it selects incomplete tracks, newly discovered speakers,
  and tracks still requiring a successful recovery.
- With IDs, it rebuilds exactly those users, including a currently healthy
  track when explicitly requested.

If continuation names users whose legacy post-disconnect transport tails need
recovery, pass those user IDs explicitly even when `tracks.json` marks their
tracks complete. Repeat recovery after upgrading if the named user was last
recovered by an older EchoScribe version; that recovery could not include the
newly recognised tail.

Recovery accepts recording-stage sessions in `recording`, `recorded_clean`,
`recorded_incomplete`, or `awaiting_operator` without work/results authority.
It refuses while a recording or other mutating session operation holds the
exclusive lease. For an interrupted recording with no finalisation checkpoint,
the original stop time and any missing buffered suffix remain unknown; recovery
records that interruption durably and requires every routine track to be
rebuilt before continuation. It can reconstruct missing track manifest entries
from attributable journal activity, but does not silently replace malformed
metadata. For an interrupted format-2 capture, recovery records the last
usable packet byte and complete event count in `session.json`. It preserves
both raw files and uses that cutoff for replay and continuation. A historical
format-1 packet journal whose timing settings have been lost requires
`reconstruct` with an explicit scale.

Recovery writes through the normal `.flac.part` to `.flac` publication
lifecycle, updates `tracks.json`, records durable recovery evidence, and leaves
the session in `awaiting_operator`. It never continues the pipeline
automatically. It refuses if any packet cannot be attributed to a Discord
user, or while an interrupted `reconstruct` is pending.

### 10.5a `echoscribe reconstruct <session> [N/D]`

Rebuilds every routine track of a stopped session from its packet journal,
including a `complete` session. Use it to repair older recordings whose
playout-derived tracks are missing captured audio. Recording evidence is
never changed: the journals, participant snapshot, recording times and failure
history are kept.

The command:

1. reconstructs every track into `tracks/.packet-reconstruction/` and fully
   verifies each one; if anything fails, nothing in the session changes;
2. withdraws the old work items, results and transcript, and moves those files
   to `transcription/superseded/<time>/`;
3. replaces the tracks and `tracks.json`;
4. leaves the session `ready_for_transcription`.

If it is interrupted after step 1, run the same command again to finish. Other
recovery and continuation commands refuse until it has.

`N/D` is an exact arrival-clock scale applied to packet arrival times. New
recordings default to `1/1`. Older recordings (packet journal format 1) need an
explicit value. The command prints the recording's own evidence for choosing
it: the median arrival time per 20 ms of continuous speech, and the ratio of
wall duration to last packet arrival. Use the scale both agree on, for example
`10/9` when arrivals average 18 ms. Without a scale it prints that evidence
and stops. The chosen scale is recorded in `tracks.json`.

Then transcribe with your chosen settings:

```sh
echoscribe reconstruct recordings/session-... 10/9
echoscribe continue recordings/session-... echoscribe.toml
```

### 10.6 `echoscribe continue <session>`

Validates recording recovery only. It requires a format-3 or format-4
`awaiting_operator`, `recorded_clean`, or `recorded_incomplete` session without
transcription results. For a stranded `recording` state, use explicit
`recover` first.

The command re-reads the authoritative journals, requires every packet (or, in
older sessions, every decoded frame) to be safely attributable, checks that
`tracks.json` describes those journals, verifies complete routine tracks, and
refuses unresolved recording-integrity faults. On success it advances to
`ready_for_transcription`; it does not transcribe because no configuration was
provided.

### 10.7 `echoscribe continue <session> <config>`

Continues the one-stop pipeline from the stage established by current durable
authority:

- recovered recording: validate recovery, then proceed;
- `ready_for_transcription`: reuse or build work items, then transcribe;
- `transcribing`: controlled restart from the contiguous committed prefix,
  without rewind;
- known transcription failure: apply the configured durable rewind and resume;
- accepted manifest or pre-results orchestration failure: retry that boundary
  without unnecessarily repeating recording recovery validation.

This command never performs track recovery. Run `recover` first when routine
tracks are incomplete, or explicitly recover any post-disconnect tail users
named by continuation even when their tracks are marked complete.

### 10.8 `echoscribe build-work-items <session> <config>`

Builds `transcription/work-items.jsonl` without running Parakeet. It requires
`ready_for_transcription`, complete routine tracks, healthy required session
artefacts, and safe attribution of all decoded activity.

The command reads `segmentation.merge_gap_ms`, uses the immutable session-local
participant snapshot, sorts items globally and deterministically, and
atomically replaces any previous manifest. Workflow state remains
`ready_for_transcription`.

### 10.9 `echoscribe transcribe <session> <config>`

Runs the explicit transcription stage.

- First invocation requires `ready_for_transcription` and a published work
  manifest.
- Explicit controlled restart accepts `transcribing`, validates the contiguous
  result prefix, rebuilds partial text, and resumes at the next item without
  rewind.

After a known worker failure which has moved to `awaiting_operator` or
`transcription_failed`, use configured `continue` so the durable rewind and
failure protocol is applied.

When `segmentation.vad_enabled = true`, every selected detector checks each
complete resampled range. A range is admitted if at least `vad_min_votes`
detectors detect speech. VAD does not trim the range. Rejected ranges skip
Parakeet; admitted ranges are decoded once with the configured phrase boosting.
With VAD disabled every range is decoded and no VAD models are loaded.
Rejected ranges and empty hypotheses receive normal complete JSONL results
with empty text and no human-readable transcript line.

For example, three detectors with a quorum of two use majority voting.
A quorum of one admits on any positive vote; a quorum equal to the number
of detectors requires unanimity. To use standalone Silero, select only
`silero` and set `vad_min_votes = 1`.

The worker prints aggregate VAD and decode counts on successful completion.
VAD loading or inference failure stops the worker rather than silently
disabling the gate.

### 10.10 `echoscribe retranscribe <session> <config>`

Runs a complete replacement transcription of a healthy `complete` session.
It validates the existing complete transcript and recording evidence, rebuilds
work items with the current `merge_gap_ms` and immutable session participant
snapshot, and starts the normal production worker at sequence 1 with the current
transcription settings.

The new manifest, results and readable transcript are staged in a separate
generation. One atomic `session.json` replacement publishes all three paths
together only after every result and the final transcript validate. A worker,
validation or publication failure leaves the old complete set authoritative and
the workflow state remains `complete`; retranscription is not continuation or
failure recovery.

To exclude someone from an existing completed session, apply the explicit
historical-policy migration and then retranscribe:

```sh
echoscribe set-transcription-policy \
  recordings/session-... \
  123456789012345678 false
echoscribe retranscribe \
  recordings/session-... \
  echoscribe.toml
```

Do not edit the session-local `participants.toml` by hand. The policy command
acquires the session lease and changes only that participant's materialised
`transcribe` value. Editing the operator's source participant file affects
future sessions only.

### 10.11 `echoscribe set-transcription-policy <session> <user-id> <true|false>`

Explicitly migrates only a completed session snapshot's transcription policy.
It does not rebuild work items or start transcription; run `retranscribe`
afterwards. If the user has no snapshot entry, EchoScribe adds one with normal
format-appropriate defaults and the requested policy. This exceptional command is the
supported route for historical snapshots, which otherwise remain immutable.

### 10.12 `echoscribe rebuild-transcript <session>`

Reconstructs the session-declared readable transcript atomically for a complete
format-5 or format-6 session. It validates the complete work and result
authorities, does not start Python, does not change structured results, and does
not change workflow state.

Because structured transcript authority is sufficient for rendering, old
journals, participant snapshots, track manifests, and FLACs are not required by
this command.

### 10.13 `echoscribe recover-wav <session>`

Replays packet and playout journals into SSRC-keyed diagnostic WAV files under
`recovered/`. This is diagnostic reconstruction, not routine user-track
recovery. The output directory must not already exist.

### 10.14 `echoscribe export <session>`

Runs the older diagnostic/migration path which replays journals into
SSRC-keyed, fully decode-verified FLAC files and writes its export manifest.
It is not the routine recovery command and is not suitable for writing over a
current session's existing `tracks/` directory. Use `recover` for current
Discord-user-keyed routine tracks.

### 10.15 Python-only diagnostic replay

`workers/parakeet/diagnose_ranges.py` replays selected existing work
items without changing workflow state, transcript authority, or published
session artefacts. It is a diagnostic helper rather than an `echoscribe`
subcommand.

Use the same Python environment as the production worker. Repeat `--sequence`
to inspect several items in one model load:

```sh
./.venv/bin/python workers/parakeet/diagnose_ranges.py \
  --config echoscribe.toml \
  --session recordings/session-... \
  --sequence 17 \
  --sequence 42 \
  --output diagnostics/session-ranges.jsonl
```

PowerShell:

```powershell
.\.venv\Scripts\python.exe workers\parakeet\diagnose_ranges.py `
  --config echoscribe.toml `
  --session recordings\session-... `
  --sequence 17 `
  --sequence 42 `
  --output diagnostics\session-ranges.jsonl
```

For each range, the helper prints acoustic measurements, the configured
VAD admission decision (or null when disabled), and unboosted and boosted
transcriptions of the same complete range. Both are decoded even if VAD
rejects the range, to distinguish acoustic admission from decoder behaviour.
The JSONL output includes the selected detectors, quorum and individual votes.

`--output` is optional and must be outside the session directory. It is
overwritten with one JSON object per requested work item. The repository-root
`diagnostics/` directory is ignored by Git and is a suitable destination;
create it first if necessary. Diagnostic JSONL is investigation evidence,
not session or transcript authority. The model is loaded once; timings
include first-use decoder overhead.

## 11. Recovery playbooks

### 11.1 Incomplete or legacy-tail recording track

1. Read the command error and shutdown telemetry.
2. Inspect the session:

   ```sh
   echoscribe inspect recordings/session-...
   ```

3. Correct the external cause first, such as disk capacity or resource
   pressure.
4. Recover all incomplete tracks or selected users. If continuation reports a
   post-disconnect transport tail, name every reported user explicitly even if
   the track is currently marked complete:

   ```sh
   echoscribe recover recordings/session-...
   echoscribe recover recordings/session-... 881203221593464864
   ```

5. Optionally perform full FLAC verification:

   ```sh
   echoscribe verify recordings/session-...
   ```

6. Validate and resume the pipeline:

   ```sh
   echoscribe continue recordings/session-... echoscribe.toml
   ```

Authoritative journal loss or corruption cannot be repaired by regenerating a
FLAC. Continuation will continue to refuse while that fault remains.

### 11.2 Transcription worker failure

Committed results are preserved. After correcting the cause—such as the Python
environment, model cache, CUDA runtime, or available storage—run:

```sh
echoscribe continue recordings/session-... echoscribe.toml
```

EchoScribe validates the result prefix and applies
`resume_rewind_seconds`. The rewind removes one contiguous suffix beginning at
the earliest committed result which overlaps the rewind window. Crash-safe
prepared/applied checkpoints prevent repeated attempts from progressively
discarding older results when no new progress was made.

There is no automatic retry.

### 11.3 Interrupted transcription without a published failure

If durable state remains `transcribing`, configured `continue` performs the
stage-aware controlled restart. The explicit equivalent is:

```sh
echoscribe transcribe recordings/session-... echoscribe.toml
```

This route retains the valid contiguous prefix and resumes at the next item
without failure rewind.

### 11.4 Damaged or missing final text only

If the session is `complete` and `work-items.jsonl` plus `results.jsonl` remain
intact:

```sh
echoscribe rebuild-transcript recordings/session-...
```

No audio is decoded or retranscribed.

## 12. Concurrency and `worker.lock`

Only one mutating offline operation may own a session at a time. Recovery,
continuation, work-item generation, transcription, retranscription, participant
policy migration, and transcript rebuilding share an operating-system file lock
at `transcription/worker.lock`.

If EchoScribe reports that another mutating operation owns the session:

- check whether a Rust or Python EchoScribe process is still running;
- wait for it to finish or investigate it;
- do not delete `worker.lock` as a remedy.

The file can remain after a clean exit. Ownership is the live operating-system
lock, not the file's existence. A Python worker inherits the locked handle, so
it continues to exclude a second writer even if its Rust parent dies. The lock
becomes available when the final owning process terminates.

Read-only `inspect` and `verify` do not take exclusive ownership.

## 13. Operational telemetry

At shutdown, EchoScribe reports:

- capture queue accepted/consumed records and drops;
- packet, event, playout and audio counts, including classified ingress drops;
- capture queue high-water mark;
- journal checkpoint and storage-sync counts;
- packet reconstruction: packets read, the largest backlog behind capture, and
  how long it took to finish after capture stopped;
- per-user tracks: packets decoded, invalid and late packets, speech runs
  (and how many were delayed to avoid overlapping earlier audio), length and
  source SSRCs;
- any unattributed packets;
- RTP sequence gaps, duplicates, and late/out-of-order packets.

Zero packet and event drops are healthy evidence. Any packet or event queue
drop, any unattributed packet, or any track writer failure prevents a clean
recording disposition. Packet and event loss blocks continuation even after
track recovery. A writer failure is recovered from the intact journals with
`recover`, then `continue`. A dropped playout record loses only real-time
evidence: it is recorded as `playout_evidence_drop` and does not affect the
audio or the disposition.

Older sessions keep their historical rules. Maintenance-only and
separate-PCM-only queue loss can be recovered from intact journals.

Diagnostic WAV is optional and failure-isolated. Enabling it may help codec or
alignment investigation, but it is not required for normal recording or
recovery.

## 14. Troubleshooting

### Configuration parse failure

EchoScribe rejects missing and unknown fields. Compare the live file with
`echoscribe.example.toml`; do not assume a successful `cargo check` validates
operator configuration.

### Participant parse failure

Check the top-level `version`, `transcript_name_source`, quoted Discord-ID table
keys, and non-empty single-line names and roles. Version 2 accepts arbitrary
roles; version-1 historical files retain their `player`/`gm` validation.

### Missing vocabulary warning

This is non-fatal. Copy `vocabulary.example.txt`, create an empty
`vocabulary.txt`, or deliberately continue without hotwords.

### Python worker is missing or cannot launch

Confirm the repository still contains
`workers/parakeet/transcription_worker.py`, then check the interpreter
selection described in section 3.4. An explicitly empty
`ECHOSCRIBE_PYTHON` is rejected.

### NeMo or another worker dependency is not installed

Activate the root `.venv` and install `requirements.txt`. Confirm EchoScribe is
selecting that interpreter rather than a different system Python.

### CUDA or model load failure

The worker exits non-zero and EchoScribe retains committed progress. Correct
the model cache, driver, CUDA libraries, or device setting, then
use configured `continue`. Do not edit `results.jsonl` to make the error vanish.

### Session is awaiting operator action

Read `session.json` failures and checkpoints, inspect journal health, and check
`tracks.json`. Use recording recovery only for derived track faults. Use
configured continuation for transcription or post-recording stage failures.

### Continuation requires post-disconnect transport-tail recovery

The named user's current FLAC may be marked complete but still predate
tail-aware recovery. Rebuild each user named by the error, then retry the same
continuation command:

```sh
echoscribe recover recordings/session-... <reported-user-id>
echoscribe continue recordings/session-... echoscribe.toml
```

Repeat the recovery even if that user was recovered before EchoScribe gained
post-disconnect tail attribution. Older generic recovery evidence does not
prove that the tail is present in the FLAC.

### Unattributed packets

Audio arrived on an SSRC which never received a Discord user mapping, so
EchoScribe cannot say whose speech it is and will not guess. The session stops
at `awaiting_operator` with an `unattributed_packets` failure naming the SSRCs
and packet counts. Recovery and continuation refuse while this remains. Inspect
the session to see the SSRC's timing and mapping evidence before deciding what
to do.

### An interrupted `reconstruct`

If `reconstruct` stopped after withdrawing the old transcription, the session
is `awaiting_operator` and other commands refuse with a message to run it
again. Re-run the same `reconstruct` command with the same scale.

### A `.flac.part` file can be played

Playability is not completeness. The `.part` suffix and `tracks.json` state are
the relevant disposition; recover the track before continuation.

### Transcript and JSONL disagree

JSONL is authoritative. Controlled restart reconstructs partial text. For a
complete session, use `rebuild-transcript`.

### Expected speech is absent from the transcript

An empty structured result may have been rejected by the configured VAD policy or produced by
Parakeet. Identify the corresponding sequence in
the session-declared work manifest and use the diagnostic replay helper in
section 10.15. Do not edit the result or transcript files to force acceptance.

For an older recording, the speech may also be missing from its
playout-derived audio. The packet journal often still contains it; see
`reconstruct` in section 10.5a.

## 15. Data handling and backups

The main configuration contains a Discord bot token and should remain private.
Participant snapshots and event journals contain Discord user IDs and display
identity evidence. Transcripts contain everything captured, including social
conversation which may be unrelated to the game.

Diagnostic replay JSONL can contain the same participant identity, source
paths, decoded text, confidence evidence, and timing information. Handle it as
session data even when it is written outside the session directory.

For a recoverable backup, preserve the entire session directory. In particular,
retain `session.json`, all three journals, the participant snapshot, and event
evidence together. Copying only the final transcript preserves the readable
product but not recording recovery or structured provenance.

Session artefact paths recorded in `session.json` are relative to the session
directory. EchoScribe rejects absolute paths and paths which escape it.

## 16. Legacy pipeline

The pre-rewrite Discord.js/Python capture, filtering, VAD-rescue,
transcription, and deduplication stack is preserved under
`archive/legacy-pipeline/`. It is historical reference material and is not
invoked by the current Rust application.

See the legacy directory's own README and detailed pipeline document for its
operation. Do not install or invoke legacy requirements as part of the current
workflow.

## Appendix A. Parakeet model and cache

The qualified checkpoint is [nvidia/parakeet-tdt-0.6b-v3](https://huggingface.co/nvidia/parakeet-tdt-0.6b-v3).
The worker resolves the native `.nemo` file through the Hugging Face Hub
client. Other model formats in the repository are not needed.

```sh
hf download nvidia/parakeet-tdt-0.6b-v3 parakeet-tdt-0.6b-v3.nemo
```

When enabled and selected, MarbleNet and FireRed additionally resolve their
checkpoints from the Hub. They can be pre-downloaded with:

```sh
hf download nvidia/Frame_VAD_Multilingual_MarbleNet_v2.0 frame_vad_multilingual_marblenet_v2.0.nemo
hf download FireRedTeam/FireRedVAD VAD/cmvn.ark VAD/model.pth.tar
```

The normal cache is `~/.cache/huggingface/hub` unless overridden by Hugging
Face environment settings. Use the Hub client to manage the cache rather
than modifying snapshot files manually. Alternative repositories must
provide a compatible NeMo transducer checkpoint; they are not automatically
qualified by changing the model name.
