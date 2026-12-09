# EchoScribe Developer Guide

This guide explains the current EchoScribe implementation to someone who wants
to understand, maintain, or extend it. It describes the application as built,
without relying on development-history or implementation-plan documents.

For installation, configuration, command syntax, and recovery procedures, see
the [User Guide](USER_GUIDE.md).

## 1. Architectural intent

EchoScribe is a recoverable recording system first and a transcription system
second.

The central rule is:

> A failure in a derived product must not silently destroy or misrepresent the
> authoritative recording evidence.

That produces a clear priority order:

1. packet, event, and workflow authority;
2. routine per-user FLAC reconstructed from journalled packets;
3. transcription;
4. future downstream consumers, including real-time playout.

Songbird's real-time playout is retained as evidence and as a separate
facility for future live consumers. Its selections, deadlines, loss
concealment and resynchronisation never determine archived audio or whether a
recording is healthy.

The design also preserves stable identities and timelines:

- Discord user ID identifies a logical participant track;
- SSRC is timestamped transport evidence and may change;
- every routine FLAC starts at session time zero;
- every transcription work item refers to a bounded range of an aligned track;
- JSONL results, rather than display text, are transcript authority.

## 2. Technology and component boundary

The repository root is one Cargo application named `echoscribe`.

- Rust owns the CLI, Discord lifecycle, live capture, recording authority,
  recovery, workflow state, offline orchestration, and process lifetime.
- Serenity supplies Discord gateway events and member identity evidence.
- Songbird supplies voice connectivity and decrypted RTP, including the
  current Discord voice encryption and DAVE handling supported by Songbird. Its
  playout decisions and decoded PCM are retained as real-time evidence and
  optional diagnostics only.
- Rust decodes journalled Opus packets itself (`opus2`, one stateful decoder
  per SSRC) and writes routine FLAC through `flac-codec`.
- A repository-owned Python worker uses Parakeet through NVIDIA NeMo for local
  transcription.
- Python never edits `session.json` and is never workflow authority.

The current Python boundary is one process per transcription invocation and one
model load per worker process. A normal session uses one worker; an explicit
restart starts a new one. The manifest/process contract is designed so a later
persistent worker can replace that process lifetime without changing recording
authority.

## 3. Repository layout

```text
EchoScribe/
├── Cargo.toml
├── Cargo.lock
├── src/
├── workers/
│   └── parakeet/
│       ├── diagnose_ranges.py
│       ├── transcription_worker.py
│       ├── requirements.txt
│       └── tests/
│           ├── test_diagnose_ranges.py
│           └── test_transcription_worker.py
├── docs/
├── archive/
│   └── legacy-pipeline/
├── echoscribe.example.toml
├── participants.example.toml
├── vocabulary.example.txt
├── requirements.txt
├── echoscribe.ps1
└── echoscribe.sh
```

`Cargo.lock` is tracked because EchoScribe is an application. The root Python
`requirements.txt` delegates to the worker-specific requirements file.

The root launchers contain no application logic. They resolve `Cargo.toml`
relative to themselves, preserve the caller's working directory, and invoke:

```text
cargo run --release --manifest-path <root>/Cargo.toml -- <arguments>
```

## 4. Rust module map

| Module | Responsibility |
|---|---|
| `main.rs` | CLI parsing, live Discord lifecycle, handler registration, shutdown, and entry into one-stop orchestration. |
| `config.rs` | Strict TOML schemas, live configuration, offline stage projections, relative path resolution, and vocabulary parsing. |
| `participants.rs` | Versioned participant TOML validation, attribution policy, defaults, and canonical session snapshots. |
| `artifacts.rs` | Canonical session artefact names and independent format versions. |
| `session.rs` | Versioned `session.json`, state transition table, event records, validation, and atomic authority replacement. |
| `telemetry.rs` | Songbird callback adapter, non-blocking capture submission, and RTP continuity telemetry. |
| `capture.rs` | Session startup transaction, bounded ingress queue, authoritative consumer, shutdown, finalisation, and recording disposition. |
| `journal.rs` | Versioned packet journal read/write format (format 2 records event order; format 1 readable). |
| `playout.rs` | Versioned playout journal: real-time evidence, and historical routine-audio authority for playout-derived sessions. |
| `identity.rs` | Streaming SSRC-to-user packet attribution, display-name fallback, and disconnect grace. |
| `reconstruction.rs` | The single packet reconstruction engine: canonical journal ordering, per-SSRC reordering and Opus decode, run placement, FLAC sink, provenance. |
| `diagnostics.rs` | Optional live and recovered SSRC-keyed WAV writers. |
| `live_flac.rs` | Live reconstruction stage that follows the durable journals on its own thread and writes one FLAC per Discord user. |
| `track_manifest.rs` | Versioned routine track manifest, including format-3 segments and provenance, validation and atomic publication. |
| `flac_tracks.rs` | Older explicit SSRC-keyed offline FLAC export and full-decode verification. |
| `recover.rs` | Playout journal replay for diagnostic WAV, legacy export and historical playout-derived sessions. |
| `routine_recovery.rs` | User-keyed routine FLAC regeneration (packet reconstruction, or historical playout replay), publication, and durable recovery evidence. |
| `packet_repair.rs` | `reconstruct`: staged, verified rebuild of every track of a stopped session from its packet journal. |
| `continuation.rs` | Recording-recovery validation and transition back to `ready_for_transcription`. |
| `work_items.rs` | Candidate ranges from reconstructed segments (or historical playout replay), merge policy, refinement interface, stable global work manifest. |
| `operation_lease.rs` | Exclusive per-session operating-system lock shared by recording, finalisation and mutating offline operations. |
| `stage.rs` | Distinguishes pre-acceptance refusal from failure after a pipeline stage has begun publication. |
| `transcription.rs` | Rust worker orchestration, result-prefix validation, failure publication, rewind continuation, and transcript rendering. |
| `orchestration.rs` | One-stop post-recording coordinator and stage-aware configured continuation. |
| `retranscription.rs` | Completed-session replacement staging and atomic generation publication. |
| `participant_policy.rs` | Explicit leased migration of one historical snapshot's transcription Boolean. |
| `inspect.rs` | Read-only current/legacy session and authoritative-journal inspection. |
| `verify_tracks.rs` | Explicit full-decode verification of complete routine FLAC tracks. |

The Python worker owns only:

- strict work-manifest parsing;
- bounded source-range extraction with SoundFile and in-memory TorchAudio resampling;
- optional whole-range acoustic admission through configurable VAD voting;
- single-pass Parakeet decoding with native phrase boosting;
- one Parakeet model instance;
- sequential inference;
- synchronised append of one result and one text line per item.

`diagnose_ranges.py` is a separate, operator-invoked replay helper. It may
import side-effect-free worker functions, but it is not launched by Rust and
has no workflow or transcript authority.

## 5. System data flow

### 5.1 Live path

```text
Discord gateway                     Discord voice
       |                                  |
       | member and voice state           | RTP, playout, decoded PCM
       +-------------------+--------------+
                           v
                  Songbird callbacks
                           |
                    non-blocking send
                           v
             bounded capture ingress queue
                           |
                authoritative consumer
           +---------------+----------------+
           |               |                |
           v               v                v
   packets.dat +     playout.dat       optional WAV
   events.ndjson     (evidence)        (playout PCM)
           |
   durable files, read behind capture
           v
   live reconstruction thread (shared engine)
           |
   per-user FLAC writers
```

The callback queue carries packet, event and combined playout/decoded-audio
records. It is bounded at 4,096 records. Callbacks use `try_send`; they never
wait for capacity or perform file/codec work.

The single capture consumer owns authoritative ordering and all journal
writers. It never hands audio to the FLAC stage: the journal files are the
queue between them, so a slow derived consumer cannot cause accepted
recording data to be dropped.

### 5.2 Post-recording path

```text
authoritative journals + events + tracks.json + participant snapshot
                              |
                              v
                    chronological range builder
                              |
               published or staged work manifest
                              |
                              v
                   Rust transcription orchestrator
                              |
                   one Parakeet worker
                              |
                 +------------+-------------+
                 v                          v
       published or staged results    temporary partial text
                 |                          |
                 +------------+-------------+
                              v
                  validated readable transcript
                              |
                              v
            session.json names authoritative paths
```

Normal one-stop orchestration acquires one session operation lease after live
recording finishes and holds it continuously through the entire diagram.

## 6. Authority and regenerability

Not every file which looks useful has equal standing.

| Artefact | Authority | Regenerable? |
|---|---|---|
| `session.json` | Workflow authority and internal artefact manifest | No |
| session `participants.toml` | Immutable participant context for that session | No |
| `packets.dat` | Decrypted packet recording authority | No |
| `events.ndjson` | Identity, mapping, disconnect, and continuity-failure evidence | No |
| `playout.dat` | Real-time playout evidence; routine-audio authority only for historical playout-derived sessions | No |
| routine FLAC | Derived aligned audio product | Yes, when journals/evidence remain healthy |
| `tracks.json` | Derived track disposition, write positions and provenance | Reconstructable only with retained evidence/context |
| `work-items.jsonl` | Deterministic derived transcription plan | Yes from healthy recording artefacts and the chosen segmentation setting |
| `results.jsonl` | Structured transcript authority | Only by retranscription |
| partial/final text | Human-readable derived view | Yes from validated results |

This distinction drives failure behaviour. A playable `.flac.part` is not
promoted to complete. A plausible `transcript.txt` is not accepted over
contradictory JSONL authority.

## 7. Persistent formats

### 7.1 Session formats

Current `session.json` readers accept formats 3, 4, 5, and 6:

- format 3 predates the work-manifest description;
- format 4 is the format used when a new recording session starts and may
  optionally describe `work-items.jsonl`;
- format 5 requires both work-item and result descriptions and belongs to the
  transcription workflow;
- format 6 is complete-only and explicitly references a work manifest, results
  and readable transcript in one published retranscription generation.

Format 2 remains available only through the read-only inspector.

The `files` object is an internal manifest for authoritative or cross-stage
artefacts. Format-3 to format-5 paths are fixed. Format-6 transcription paths
must share one directory below `transcription/retranscriptions/`. All paths are
relative and independently versioned; readers reject absolute paths, parent
traversal, and unexpected paths/formats.

Adding a field to a `deny_unknown_fields` structure without a format bump breaks
older readers even if the new field is optional. Treat persistent schema
changes as versioned compatibility decisions, not ordinary struct edits.

### 7.2 Independent artefact versions

Current independent versions are:

- participant snapshot: 2, with format 1 still readable;
- packet journal: 2, with format 1 still readable;
- routine track manifest: 3 for packet-reconstructed tracks; formats 2 and 1
  (playout-derived, tied to the participant snapshot format) remain readable
  for historical sessions with format-1 packet journals;
- work-item records: 2, with format 1 still readable;
- transcription result records: 2, with format 1 still readable;
- readable transcript: 2, with format 1 still readable;
- event journal: 2, with event format 1 still readable;
- packet and playout versions declared by their owning modules.

The event journal is newline-delimited JSON. Work and result authorities are
also JSONL. A newline-terminated malformed record is durable bad evidence and
must not be silently skipped. Only a non-newline-terminated final byte tail is
eligible for narrowly defined crash repair.

### 7.3 Participant context compatibility

The main configuration references a separate Discord-user-ID-keyed participant
TOML file. Current format 2 supports an optional `name`, an arbitrary non-empty
single-line `role` defaulting to `participant`, and `transcribe` defaulting to
`true`. `transcript_name_source` defaults to `discord`; `name` attribution uses
the configured name with an observed-Discord-name fallback. Missing mappings
are therefore ordinary recorded and transcribed participants.

Session creation writes a canonical session-local snapshot and materialises
those defaults. `session.json` references the snapshot rather than embedding
participant entries. Later stages use this immutable snapshot, not the mutable
operator source. Format-1 snapshots retain their historical optional
`character`, `player`/`gm` role validation, Discord attribution, and
`transcribe = true` compatibility default. `set-transcription-policy` is the
sole supported route for changing that Boolean in historical session
authority; it does not otherwise migrate the snapshot format.

### 7.4 Workflow states

The transition table is explicit rather than ordinal:

```text
recording
    -> recorded_clean
        -> ready_for_transcription
            -> transcribing
                -> complete

recording
    -> recorded_incomplete
        -> awaiting_operator
            -> ready_for_transcription       # after explicit recovery validation

transcribing
    -> transcription_failed
        -> awaiting_operator
            -> transcribing                  # explicit configured continuation

recorded_clean -> awaiting_operator          # failed ready publication
ready_for_transcription -> awaiting_operator # accepted post-recording stage failure
```

Every transition is validated before atomic persistence. Failure records are
append-only evidence; successful repair does not delete history.

Packet reconstruction (`reconstruct`) is the one route out of a stopped state,
including `complete`, back to the ready boundary:

```text
any stopped state
    -> awaiting_operator         # packet_reconstruction_started; format 4,
                                 # work/result/transcript references removed
        -> ready_for_transcription   # packet_reconstruction_published
```

The started checkpoint opens a new epoch. Checkpoint evidence recorded before
it, such as `work_manifest_built`, recovery checkpoints and transcription
resume targets, remains in history but no longer describes current authority.
`SessionRecord::current_epoch_checkpoints` is the only view used for those
decisions. While a started reconstruction has not published, recovery and
continuation refuse and direct the operator to run `reconstruct` again.

## 8. Session creation as a transaction

`capture::start` treats startup as a small transaction:

1. allocate a new session directory under a cleanup guard;
2. create and initialise the packet, event, and playout writers;
3. create fallible downstream capture components;
4. write and synchronise the canonical participant snapshot;
5. publish `session.json` as the final startup commit point;
6. disarm cleanup and spawn the consumer.

If any pre-publication step fails, the newly allocated directory is removed.
No valid-looking `recording` session is left behind with missing journals.

## 9. Live capture in detail

### 9.1 Gateway identity

Serenity supplies identity evidence in two routes:

- `guild_create` seeds members already present in the configured voice channel;
- `voice_state_update` handles joins, changes, and departures.

Bots are ignored. No HTTP member lookup is needed. Display-name preference is:

1. server display name/nickname;
2. global display name;
3. username;
4. numeric Discord user ID.

Format-2 participant policy may select a configured name for transcript-line
attribution. The observed Discord name remains separate provenance in work and
result authority.

### 9.2 Songbird evidence

`VoiceTelemetry` registers one global handler for:

- speaking-state updates, which carry SSRC-to-user mapping evidence;
- RTP packets, retained as decrypted packet records;
- voice ticks, which supply Songbird's real-time playout decisions, losses and
  decoded PCM.

Each playout decision and its optional decoded PCM occupy a single ingress
record. They are journalled as real-time evidence and feed the optional
diagnostic WAV; they are not routed to routine tracks. A rejected combined
record counts as one queue drop and increments both applicable playout and
audio loss counters.

Callback telemetry is observational. Authoritative persistence happens in the
capture consumer. Packet journal format 2 appends, to each format-1 record
body, a little-endian u64 counting the event-journal records written before
the packet in consumer order. This reproduces the exact interleaving of
identity evidence and packets for replay.

### 9.3 Journal durability

The consumer uses buffered writers. Current tuning is:

- 256 KiB writer buffers;
- structural flush/checkpoint every 5 seconds;
- storage data synchronisation every 30 seconds;
- final flush and synchronisation during shutdown.

The writer synchronises each identity event before stamping subsequent
packets with its event position. Checkpoints and shutdown also synchronise
dependent writes in event-first order.
Any packet or event enqueue rejection is an authoritative recording-integrity
fault (`capture_authoritative_drop`). A playout-only rejection loses real-time
evidence only; it is recorded as `playout_evidence_drop` and does not affect
archived audio or the recording disposition. A playout file creation, write,
flush or sync error disables that writer and records `playout_evidence_io`.

### 9.4 Packet attribution

Packets arrive by SSRC but routine tracks are keyed by Discord user ID.
`identity::PacketAttribution` never guesses:

- positive mapping evidence owns an SSRC from then on;
- a packet with no positive mapping is held, without a deadline, and released
  to the next positive mapping journalled for its SSRC (delayed identity);
- disconnect evidence retires each positively mapped SSRC of that user into a
  100 ms half-open grace interval measured on packet arrival time; packets
  after it are held like unmapped audio;
- a reconnect on a new SSRC routes to the same user track;
- packets still held when the journals end are explicitly unattributed. This
  records `unattributed_packets`, stops at the operator boundary, and makes
  continuation refuse.

Attribution consumes events and packets in one canonical order. For format-2
journals that is the recorded event position. Historical format-1 packets are
placed after every event whose timestamp does not exceed their arrival time.
Held packets are retained in memory until resolution, so a long-unmapped SSRC
grows memory, roughly 10 KB/s per SSRC, rather than losing audio.

### 9.5 Diagnostic WAV

When enabled, Songbird's decoded playout PCM is sent by SSRC to the optional
diagnostic writer. Its errors abandon diagnostics without damaging journals or
routine FLAC.

### 9.6 Packet reconstruction and the live FLAC stage

`reconstruction.rs` is the only implementation that turns journals into
routine audio. Live recording, `recover`, `reconstruct` and continuation
validation all use it. It is a deterministic function of the journal contents
and the arrival-clock scale. New manifests record algorithm 2 and a one-second
lookahead measured in journal arrival time.

- **Ownership and decoding.** Each journal-supported transport lifetime gets
  a fresh Opus decoder and extended RTP sequence space. Positive owner changes
  and a positive mapping after disconnect start new lifetimes. Repeated
  active mappings keep the current lifetime. The disconnect grace interval
  can still attribute a retiring transport's final packets.
- **Ordering.** Journal-wide progress advances lookahead for every transport,
  including startup. Each user's earliest buffered run must be eligible before
  it can be appended. A disconnect orders the retiring generation before the
  replacement. Within a generation the scheduler merges transport heads by run
  anchor, with lifetime order breaking ties. Packets within a lifetime retain
  sender sequence order.
- **Placement.** A contiguous sequence and timestamp advance by the previous
  packet's native decoded length. A new run uses scaled arrival time. When its
  head arrives behind a contiguous successor, the engine projects the
  successor's arrival back by their native sample distance. Overlapping runs
  retain all their samples. Empty or undecodable packets end a run.
- **Exceptional replay.** If evidence precedes a user's committed order, the
  consumer defers that track. It also defers a track when a gap fill connects
  an earlier-arriving successor to a run and changes its committed start.
  At finalisation it reads the journals again,
  buffers the affected user's complete input and uses the same ordering,
  decoding and placement functions. It replaces the unpublished output and
  verifies the FLAC before publication. Other users retain incremental output.
- **Accounting.** Exact duplicate packets are counted and skipped. Conflicting
  packets with the same key, or a journalled RTP header that disagrees with
  its metadata, are hard errors. Undecodable payloads are counted, add no
  samples and end the run.

The live stage runs this engine on a dedicated thread that follows
`packets.dat` and `events.ndjson` as they are flushed. It reads only complete
records and waits for the events a packet depends on. It may fall behind
capture and catch up in batches, but it never blocks capture and cannot drop
accepted data. Each user's writer:

- starts as `tracks/user-<id>.flac.part` on first audio;
- inserts leading and internal silence to reach each run's sample position;
- accepts successive SSRCs belonging to the same user;
- is abandoned, not restarted, after an encoder error. Timing continues, and
  the track is recovered later from the journals.

Routine tracks are aligned mono 48 kHz FLAC sourced from 16-bit PCM and are
written incrementally during recording. Normal creation does not require a
whole-session post-recording export. Because the stage and offline replay run
the same engine over the same journals, their PCM, sample positions and work
items agree.

Track manifest format 3 records, per track, the exact `segments` (half-open
sample ranges) written from decoded packets, together with packet accounting.
At manifest level it records provenance: source, algorithm, packet journal
format, attribution mode, arrival-clock scale, reorder window, packet and
duplicate counts, and per-SSRC attribution with held-for-identity counts.
A track rebuilt with complete input records `complete_ordering`. A user whose
attributed packets were all undecodable has state `no_decodable_audio`,
zero segments, and an empty path. The packet counts remain available and
work-item generation skips that user. An encoder failure makes the track
incomplete and leaves its contiguous sample prefix unknown.

### 9.7 Historical playout-derived alignment

Sessions with format-1 packet journals and track manifests 1 or 2 keep their
playout-derived audio until explicitly reconstructed.

Playout journal format 3 extends the 31-byte format-2 record body to 47 bytes
by appending two little-endian u64 fields: elapsed nanoseconds at the original
playout callback and the number of event-journal records preceding the
decision in consumer order (including generated events). The raw decoded
sample count is retained. At tick `t` a routine frame starts at absolute
sample `t * 960`. Loss concealment contributes at most
960 samples to routine PCM, regardless of the larger buffer returned by the
voice library. Genuine decoded packets retain their complete sample counts.
An overlap with previously written audio is a track continuity fault, not a
reason to silently truncate speech. Diagnostic SSRC output retains raw PCM.

Existing format-2 sessions retain their historical routine-track alignment
and loss-concealment lengths when recovering or rebuilding work items. The
journal header and session declaration must agree; a format-2 journal is not
automatically converted to format 3.

Historical failure evidence keeps its original meaning for those sessions.
`capture_routing_tick_drop` (maintenance-only loss of the retired router's
ticks) requires every affected track to be recovered before continuation.
Format-2 aggregate queue failures remain recoverable when their counts
establish that only separately queued decoded PCM was lost.

## 10. Shutdown and track publication

Ctrl-C, gateway termination, voice join failure, observed departure of the
recording bot from the configured channel, and capture-consumer termination
converge on the same top-level route. The main recording task owns the join
future, so stopping cancels an outstanding join and repeated Ready events
cannot initiate a second join.

1. close callback acceptance at the recording cutoff;
2. request voice leave if a call exists;
3. shut down the gateway;
4. close and drain all accepted capture records;
5. flush and synchronise the journals;
6. declare the journals complete to the live reconstruction stage, which
   reads them to the end, releases all reordering and held state, and
   finalises and synchronises every encoder;
7. publish track dispositions with segments and provenance;
8. publish workflow state.

The shutdown report includes the reconstruction stage's packet count, its
maximum observed backlog behind capture, and the drain time after the journals
were declared complete.

Callbacks completing after the cutoff are not queue drops. The cutoff
serialises with in-flight callbacks so no new partial voice tick is admitted
after it. A membership fault sets the cutoff immediately upon observation;
an intentional leave after shutdown begins is not a membership fault.
Unexpected consumer termination wakes orchestration without requiring
Ctrl-C. The reconstruction stage is always joined, whatever the consumer
outcome, before the terminal session update.

If the live stage fails outright, finalisation records `live_reconstruction`,
scans the journals to list every attributable user, and publishes all of their
tracks as incomplete for `recover`.

For each healthy routine track, finalisation performs:

```text
finish encoder
    -> synchronise .flac.part
    -> rename to .flac
    -> synchronise tracks directory
```

If the directory sync after rename fails, publication attempts to roll back to
`.flac.part` and synchronise again. Incomplete tracks remain `.part` and carry
abandonment metadata in `tracks.json`.

Normal shutdown does not fully decode every FLAC. Encoder finalisation,
integrity metadata, synchronisation, and atomic rename define routine
publication. `verify` provides the explicit expensive whole-file check.

## 11. Authoritative replay and recovery

### 11.1 Packet-reconstructed sessions

A session uses packet reconstruction when its packet journal is format 2 or
its track manifest is format 3. For these sessions:

- `recover` first scans attribution over the complete journals, without
  decoding, to discover every attributable user. It refuses if any packet
  remains unattributed. It then selects targets as described below, and runs
  the shared engine with FLAC sinks only for those targets. It reuses the
  arrival-clock scale recorded in the existing manifest. A new format-2
  recording defaults to 1/1. A historical packet journal with missing timing
  provenance requires `reconstruct` with an explicit scale.
- Recovery of an interrupted format-2 capture persists `files.journal_cutoff`
  in the session record. It counts complete event lines and packet bytes up to
  the first torn record or unavailable event dependency. All subsequent passes
  read that prefix. Malformed complete records and decreasing event positions
  in the prefix fail validation. Both raw journals retain their original bytes.
- Each target with decodable audio is written to `user-<id>.flac.part.recovering`, fully verified
  (PCM MD5, format, exact length), and published through the normal `.part`
  lifecycle. `tracks.json` receives fresh provenance and the targets' segments.
  Non-target tracks are untouched, because reconstruction is deterministic.
- Continuation repeats the attribution scan. It requires the manifest's
  provenance (packet count, SSRC-to-user pairs, attributed packets) to describe
  the current journal, and requires every attributed user to have a complete,
  fully verified track or an explicit all-undecodable disposition.

### 11.2 Historical playout-derived sessions

`recover.rs` is the common decoder for historical playout-derived recovery and
for diagnostic export:

1. index packet records by SSRC, RTP sequence, and timestamp;
2. replay playout decisions in recorded order;
3. select the exact recorded Opus payload for packet decisions;
4. ask the per-SSRC Opus decoder for packet-loss concealment using the
   authoritative `decoded_samples` duration for loss decisions;
5. require decoded sample counts to agree with playout authority;
6. expose session tick and elapsed-time evidence to the selected writer.

Routine recovery decodes the full recorded loss duration before bounding its
format-3 PCM contribution, preserving decoder state for subsequent packets.
Work-item activity uses the same bounded duration and alignment calculation as
routine track generation.

Routine recovery, continuation and work-item construction share the mapping
resolver. For format-3 playout, the recorded event position selects the
identity state in effect at capture consumption; the original callback time
determines whether the retired SSRC's 100 ms grace period has expired. A
frame without an owner may be attributed to the next positive mapping for
that SSRC, matching late identity resolution. It cannot inherit an expired
retired owner. Missing routing stamps or event positions beyond the retained
journal are invalid. RTP arrival time is not used for format-3 attribution.

Routine recovery merges every selected user's SSRCs into one aligned FLAC.
It records started and completed checkpoints per user, publishes recovered
files through the normal `.part` lifecycle, updates `tracks.json`, and
deliberately leaves the session in `awaiting_operator`. The latest started
checkpoint invalidates earlier completion evidence for that user, including
legacy tail-specific completion. Missing derived manifest entries are
discovered from authoritative replay activity and participant/identity evidence.

Explicit recovery can atomically reopen a stranded recording boundary under
the session lease. Without a durable finalisation checkpoint, the interruption
is recorded as `recording_interrupted`, the original stop timestamp remains
unknown, and every routine track must be reconstructed before continuation.
This validates the retained evidence only; a lost buffered suffix cannot be
proved absent or recreated. With a finalisation checkpoint the recorded stop
timestamp is preserved. Continuation can validate stranded stopped-recording
states directly but cannot silently reopen `recording`.

Formats 1 and 2 retain the timestamp-based replay approximation and the
historical disconnect-tail compatibility rules. For journals produced before
the 100 ms retired-SSRC rule,
abandonment evidence is treated as a retired transport tail only when its tick
span and event timestamp place the first discarded frame inside that interval.
Every decoded replay frame must still fall within an attributable interval;
later frames remain unresolved rather than inheriting historical ownership. A
legacy tail also requires durable successful routine-track recovery for its
attributed user, because the originally published live track omitted that PCM.
Tail-aware recovery records
`post_disconnect_tail_recovery_completed_user_<id>` only after publishing the
rebuilt track. Continuation requires this specific checkpoint; an older generic
`track_recovery_completed_user_<id>` does not prove that the tail was included.

Recording continuation independently validates:

- current state and format;
- authoritative journal health;
- safe attribution of every decoded frame;
- the exhaustive set of users implied by replay;
- complete manifest coverage;
- full FLAC decode/MD5 health;
- durable evidence of required recovery attempts/results;
- absence of unresolved authoritative faults.

This avoids trusting a derived manifest to prove that its own user set is
complete.

### 11.3 Historical repair with `reconstruct`

`packet_repair.rs` rebuilds every routine track of a stopped session from its
packet journal. Its purpose is to replace playout-derived audio which omitted
captured packets. It refuses `recording` (use `recover`) and any session with
an authoritative capture fault. Format-1 journals require an explicit
arrival-clock scale `N/D`; the command prints the recording's own evidence for
one. That evidence is the median arrival time per 20 ms of contiguous media
and the wall-duration to last-arrival ratio. Format-2 journals default to
1/1. The scale is persisted as provenance and reused by later recovery.

Publication order:

1. Reconstruct every user into `tracks/.packet-reconstruction/` and fully
   verify each file. Any failure removes the staging directory and changes
   nothing.
2. `begin_packet_reconstruction`: format 4, `awaiting_operator`, references to
   work items, results and transcript removed, epoch started.
3. Move the fixed-path `work-items.jsonl`, `results.jsonl`, `transcript.txt`
   and `transcript.partial.txt` to `transcription/superseded/<unix-millis>/`.
4. Rename each staged track over `tracks/user-<id>.flac` and remove any
   `.flac.part`. Publish the format-3 manifest.
5. `publish_packet_reconstruction`: manifest format 3, `ready_for_transcription`.

An interruption after step 2 leaves a pending reconstruction which only
`reconstruct` can complete. Recording times, failures, checkpoints and the
journals are never modified. Earlier retranscription generation directories
remain on disk, unreferenced.

## 12. Work-item generation

Candidate activity never comes from audio-energy VAD. For packet-reconstructed
sessions (track manifest format 3) it is exactly the `segments` written to
each FLAC, read from `tracks.json` without replaying journals. Historical
playout-derived sessions replay their playout decisions with the alignment
their own tracks used. A work manifest therefore always describes the audio
its source tracks actually contain, never replaced files beneath old offsets.

Nearby same-user ranges are merged when the intervening gap is no greater than
`merge_gap_ms`. Different speakers remain separate even when they overlap.

The builder then:

1. validates track/session alignment;
2. passes candidates through the `RangeRefiner` interface;
3. materialises participant name, role, attribution and transcription policy
   from the session snapshot;
4. removes `transcribe = false` participants;
5. sorts globally by start time with stable tie-breakers;
6. assigns `session-id:000001` style IDs only after exclusion;
7. atomically replaces `transcription/work-items.jsonl`;
8. publishes the file description and `work_manifest_built` checkpoint in one
   `session.json` replacement.

`NoopRefiner` remains the current implementation. The active speech-presence
gate is deliberately later, over the exact extracted range in the Python
worker, so it cannot change the published work-item timestamps, IDs, ordering,
or attribution. A future boundary-refining VAD may still implement this seam
when range adjustment or splitting is explicitly required.

Repeated work-item generation while still ready replaces rather than appends.
Stable input and settings produce stable ordering and IDs.

Format-2 work items keep `discord_user_id` and `discord_name` as observed
identity provenance, carry optional `name` and arbitrary `role` context, and
store the selected effective line attribution in `speaker`. Result records
repeat the same fields exactly. Format-1 work and result records retain their
historical `character` field and remain strictly readable.

The producer orders exact sample-domain starts before converting records to
milliseconds. Distinct starts can therefore collapse to the same
published `start_ms`. Sequence retains the producer's deterministic order in
that case: manifest validation rejects decreasing millisecond starts, but does
not invent a new tie-break from other lossy published fields.

## 13. Transcription process boundary

### 13.1 Before launch

Rust validates current session authority, complete tracks, the work manifest,
and source ranges. On first transcription it:

1. creates and synchronises empty `results.jsonl`;
2. atomically upgrades the session from format 4 to format 5;
3. publishes the result description and transition to `transcribing` together;
4. launches Python only after that durable update succeeds.

This guarantees that a running worker never writes results which workflow
authority does not know about.

### 13.2 Worker invocation

Rust resolves `workers/parakeet/transcription_worker.py` from the
compile-time Cargo root. It passes explicit paths, the next global sequence,
model repository, device, decoding strategy, beam width, the validated
`vad_enabled` Boolean, detector selection and minimum vote count, three
phrase-boosting parameters and repeated `--hotword=phrase` arguments.
Python does not parse the main TOML.

The main configuration schema is version 2; participant and persistent
recording/result formats are unchanged. The decoding strategy is
`malsd_batch` or `greedy_batch`; beam width must be positive, and context
score, depth scaling and boosting tree alpha must be finite and non-negative.
VAD detector names must be unique members of `silero`, `marblenet`, and
`firered`; the list must be nonempty and the vote count must be between
one and the selected detector count. Missing detector and quorum settings
default to Silero alone and one vote, respectively.

`ECHOSCRIBE_PYTHON` selects the interpreter when it is non-empty. Otherwise
Rust prefers the repository-root virtual environment and then the platform
Python command. Offline transcription loading does not require Discord
credentials or the mutable participant source. Vocabulary is resolved relative
to the named configuration; missing, empty, and comment-only files are
warning-only, while other read failures and invalid UTF-8 are fatal.

The worker validates the manifest and result-prefix count before loading one
FP32 NeMo checkpoint per invocation. If there is no remaining work it exits
without loading the model or VAD. For each remaining item it:

1. resolves the source inside the session directory;
2. reads only the requested mono 48 kHz range using SoundFile;
3. resamples the bounded range to 16 kHz in memory using TorchAudio;
4. if configured, evaluates each selected VAD on the complete range;
5. skips Parakeet if fewer than the configured minimum votes admit speech,
   otherwise decodes the complete
   range once with the configured Parakeet decoder and native phrase tree;
6. normalises the best hypothesis to one physical text line;
7. appends and synchronises the JSONL result;
8. appends and synchronises the corresponding partial-text line only when the
   normalised text is non-empty.

Both VAD rejection and an empty hypothesis commit a normal complete result
with empty text. Admission does not trim the range. Each selected VAD model
is loaded once per invocation when enabled; load or inference errors propagate
as worker failure. Every selected detector is evaluated, even if the quorum
has already been reached. Aggregate VAD and decode counts are emitted on
completion.

`workers/parakeet/speech_admission.py` owns the detector adapters and vote
aggregation. Silero uses native timestamps and defaults. MarbleNet uses
`nvidia/Frame_VAD_Multilingual_MarbleNet_v2.0` in FP32, with valid encoded
20 ms frames, speech onset probability 0.5, exit probability 0.35,
100 ms minimum silence and strictly greater than 250 ms speech duration.
FireRed uses `FireRedTeam/FireRedVAD` and native timestamp post-processing,
with signed 16-bit PCM input. A nonempty timestamp list is a positive vote.
MarbleNet and FireRed use the configured transcription device; Silero
uses its native CPU loading path. With VAD disabled no detector is loaded.

The requested end is rounded from milliseconds to frames. Clamping to physical
EOF is allowed only for the maximum 47-frame 48 kHz rounding discrepancy. A
larger source shortfall or short read fails before either output is committed.

### 13.3 Native phrase boosting

The configured Hugging Face repository supplies a native NeMo checkpoint
named after the repository basename with a `.nemo` suffix. The qualified
model is `nvidia/parakeet-tdt-0.6b-v3`. Language recognition is automatic;
there is no separate language or compute-type setting.

The decoder uses NeMo's GPU boosting tree to bias token scores, not a
natural-language prompt. The qualified settings are MALSD batched beam search
with width 5, context score 1.0, depth scaling 2.0 and boosting tree alpha 1.0.
A missing vocabulary or zero alpha disables phrase boosting. The worker
explicitly requests the best hypothesis, overriding the checkpoint's N-best
setting. The alternate greedy batched strategy is exposed but has not yet
been GPU-qualified.

The previous Whisper two-pass lexical gate has no equivalent in this worker.
Recognition remains probabilistic; no confidence threshold, stock-phrase
blacklist or semantic reconciliation is applied. Retained source audio and
atomic retranscription allow recognition errors to be investigated and corrected.

### 13.4 Result authority

Rust requires a contiguous global prefix beginning at sequence 1. Each result
must exactly match its work item's provenance and have completed status.

A VAD rejection is represented by a matching complete result with `text = ""`.
That record advances the prefix normally and is not retranscribed on restart.
Both Python incremental rendering and Rust partial/final rebuilding omit its
human-readable line.

The validator rejects:

- gaps or duplicates;
- unexpected fields or formats;
- wrong session/item identity;
- mismatched speaker, timing, or source provenance;
- newline-terminated malformed records;
- complete records after the earliest unsafe record.

Only an incomplete final byte tail may be truncated to the last validated
newline.

### 13.5 Diagnostic replay harness

`workers/parakeet/diagnose_ranges.py` reads the work-manifest path declared
by `session.json`, validates its records and selects the repeatable
`--sequence` arguments in requested order. It uses production bounded
range extraction, resampling, model loading, decoding configuration and VAD.
It does not take the session operation lease or change session authority.

The helper loads one model and compares unboosted and configured boosted
decoding of each complete range, even when configured VAD rejects the range.
It records the configured detectors, minimum vote count, individual votes
and overall admission decision (votes and admission are null when disabled),
resampled acoustic measurements including 20 ms frame RMS, work-item provenance,
configured vocabulary and decoder settings, and text and elapsed decode
time for both paths. Timings include first-use decoder overhead; they are not
steady-state benchmarks.

Optional `--output` writes diagnostic JSONL outside the session directory.
These records are investigation evidence, not transcript authority. Tests
substitute the model, decoder configuration, VAD, range and clock collaborators
and require no real model or GPU.

## 14. Transcription failure, restart, and completion

### 14.1 Controlled restart

An explicit `transcribe` entry from `transcribing` validates the prefix,
repairs only a truncated final tail, rebuilds partial text from JSONL, and starts
at the next sequence without rewind.

### 14.2 Known worker failure

After launch failure, non-zero exit, signal termination, or post-worker result
integrity failure, Rust derives diagnostics from authority as it exists after
the worker stopped. The worker may have committed more items before failing, so
the sequence originally passed at launch is not treated as current truth.

Failure evidence includes the attempted start, next uncommitted item, process
diagnostic, and—where authority is unsafe—the safe prefix length and earliest
unsafe item. Rust atomically publishes `transcription_failed`, then separately
moves to `awaiting_operator`. If the second write fails, the stranded explicit
failure state remains continuable.

### 14.3 Rewind continuation

Configured continuation applies `resume_rewind_seconds` only after explicit
operator action.

For a positive interval:

```text
committed_end = end_ms of final contiguous result
boundary = max(0, committed_end - rewind_ms)
```

The discarded suffix begins at the earliest committed result intersecting that
window. Every later result is also removed so JSONL remains one global prefix,
including when overlapping speakers have non-monotonic end times.

Before replacement, Rust records
`transcription_resume_prepared_<sequence>`. After exact result replacement and
partial-text reconstruction, it records
`transcription_resume_applied_<sequence>` while returning to `transcribing`.
An interrupted retry reapplies the same target rather than calculating a second
rewind. Failure without forward progress reuses the previous attempt boundary;
new progress permits one new calculation.

### 14.4 Completion and display repair

After zero worker exit, Rust requires one exact completed result for every work
item, deterministically rebuilds partial text from JSONL, atomically renames it
to `transcription/transcript.txt`, synchronises the directory, and transitions
to `complete` while retaining the lease. Current transcript format 2 begins
with a participant roster derived from unique work-manifest participants in
order of first appearance. Each entry shows observed Discord name,
configured/effective name, and role before the timestamped transcript body. A
historical format-1 `character` is presented as the roster name when a
replacement format-2 transcript is produced, while its transcript-line
attribution remains Discord-based.

Transcript format 1 remains the historical timestamped-line grammar. Format 2
is the roster-bearing grammar. Format-6 sessions declare either explicitly;
format-5 sessions infer it from the matching work/result metadata generation.
Validation and `rebuild-transcript` render only the declared grammar. The
line-only compatibility path is therefore confined to transcript format 1.

`rebuild-transcript` validates only complete work and result authority. It
deliberately does not return to recording journals, participant snapshots,
track manifests, or audio.

### 14.5 Complete replacement retranscription

`retranscribe` validates an existing complete format-5 or format-6 transcript,
then calls the normal work-item builder over authoritative recording evidence
with the current merge setting and immutable session snapshot. The production
worker receives unreferenced generation paths and always starts at sequence 1.

After exact result validation, Rust renders the final text into the same staged
generation. `SessionStore::publish_retranscription_complete` then performs the
only authority mutation: one atomic format-6 `session.json` replacement names
all three files. A worker, validation, crash or metadata-publication failure
therefore leaves the old complete paths and `complete` state intact. Failed
generation directories are non-authoritative.

Historical snapshots are not refreshed from configured participant data.
`set-transcription-policy` is the narrow exception: under the same lease it
atomically changes only one materialised `transcribe` Boolean. Missing entries
are inserted with the defaults appropriate to that snapshot format. The operator must invoke
`retranscribe` separately to publish a replacement transcript.

## 15. Exclusive offline ownership

Every offline command which mutates session authority or a declared artefact
uses `SessionOperationLease`:

- routine recovery;
- recording continuation;
- work-item generation;
- transcription and transcription continuation;
- complete replacement retranscription;
- completed-session transcription-policy migration;
- stage-aware configured continuation;
- final transcript rebuilding.

The lease is acquired before loading `session.json` or resolving any
session-declared path and is held through validation, file publication, worker
lifetime, and workflow updates. This prevents a delayed operation from carrying
stale in-memory authority across another command's successful update.

The lock is an operating-system file lock on `transcription/worker.lock`. The
file itself is incidental and is not listed in `session.json`. Rust duplicates
the locked handle into the Python child's stdin, so an orphan child retains
ownership. Process death releases ownership without PID records, stale-time
guesses, or manual lock deletion.

Read-only inspection and verification do not acquire the lease.

## 16. One-stop stage coordination

The recorder acquires the lease before publishing `session.json` and holds
it through capture and finalisation. After clean recording releases it,
`orchestration.rs` acquires the lease, reloads authority, and retains ownership
through work construction, result publication, Python, transcript publication,
and completion.

`StageError` distinguishes two failure classes:

- **refused**: configuration, state, or input validation failed before the
  stage accepted publication; workflow authority remains untouched;
- **accepted**: the stage passed validation and failed while publishing or
  executing; the coordinator records a durable stage failure and moves a
  ready session to `awaiting_operator` where possible.

Configured continuation routes by current format, state, artefact descriptions,
checkpoints, and matching latest failure evidence. It does not route solely on
historical failures. A stopped manifest/pre-results stage resumes directly at
that boundary; a real recording failure still undergoes full recording
continuation validation.

Internal stage functions accept an already-held lease. Do not call a public
entry point which tries to reacquire the same lease from inside the coordinator.

## 17. Durability patterns

Use these established patterns for persistent changes.

### 17.1 Atomic authority replacement

For JSON/TOML/JSONL files which are replaced:

1. create a session-local temporary file;
2. write the complete new value;
3. flush language/runtime buffering;
4. synchronise file data;
5. rename over the final path;
6. synchronise the containing directory.

Do not publish a checkpoint separately from the file reference it certifies.
For example, the work-item description and `work_manifest_built` checkpoint
are one `session.json` replacement.

### 17.2 Append authority

For transcription results:

1. append one complete JSON line;
2. flush;
3. synchronise;
4. only then append and synchronise the human text line.

The structured result wins after a crash between those steps.

### 17.3 Incomplete filename lifecycle

Derived audio uses `.part` until encoder finalisation and storage publication
are complete. Do not infer completeness by opening a partial file.

### 17.4 Startup and failure publication

Publish workflow claims last. A component must not leave `session.json`
claiming that a stage started or completed when prerequisite file creation
failed.

Durable failure recording is itself subject to storage failure. Error messages
must distinguish the original fault from failure to publish its durable record;
code must not claim durability which was not achieved.

## 18. How to extend EchoScribe safely

### 18.1 Add a configuration setting

1. Decide whether the setting belongs to live configuration, an offline stage,
   or both.
2. Add it to the strict on-disk `File*` schema in `config.rs`.
3. Validate it explicitly and expose only the resolved value needed by each
   consumer.
4. Preserve offline loaders' independence from Discord credentials and the
   mutable participant source.
5. Update `echoscribe.example.toml`, this guide, and focused parsing tests.
6. Tell operators that deployed root TOML files need updating; changing the
   example alone does not update their ignored local configuration.

Unknown fields are denied and missing required fields fail. A default is a
behaviour decision, not merely a Serde convenience.

### 18.2 Add or change a persistent artefact

1. Decide whether it is authority, a cross-stage product, or incidental output.
2. Add canonical path/format constants to `artifacts.rs` where appropriate.
3. Use session-relative paths and reject traversal.
4. Version the owning format when older readers would reject the new shape.
5. Publish file data before adding its description/checkpoint to
   `session.json`.
6. Define recovery, compatibility, and deletion semantics before coding.

Do not expand the session manifest to list every temporary, cache, lock, or
diagnostic file merely because it exists.

### 18.3 Add a mutating offline command

1. Parse all operator-controlled arguments/configuration which can be rejected
   cleanly.
2. Canonicalise the session directory.
3. Acquire `SessionOperationLease`.
4. Load and validate `session.json` only after ownership.
5. Keep every declared-path read, derived write, and workflow update inside the
   lease.
6. Split public acquisition from an internal `*_with_lease` entry if the
   one-stop coordinator may call it.
7. Classify pre-acceptance refusal separately from an accepted-stage failure.

Never treat synchronised append writes as a substitute for exclusive session
ownership.

### 18.4 Add a live derived consumer

Prefer following the durable journals, as the live reconstruction stage does:
the consumer may lag but can never cause accepted evidence to be dropped. If a
queue is unavoidable, attach it downstream of the authoritative consumer, use
a non-blocking enqueue and retain distinct metrics. Define queue-full,
worker-error, shutdown-drain, and abandonment semantics before allowing the
output to influence workflow state.

Do not add filesystem, codec, Python, HTTP, or unbounded buffering work to a
Songbird callback.

### 18.5 Extend identity or event evidence

SSRC evidence must remain timestamped. New events need clear replay semantics,
including how disconnect or replacement evidence affects current mappings.

If a new JSON event shape would not be accepted by an older strict reader,
bump the event format and retain explicit compatibility for supported earlier
formats. Numeric Discord IDs remain decimal strings in JSON authorities.

### 18.6 Add a transcription result field

The same field must be considered in:

- work-item/result format versions;
- Rust Serde structures and exact provenance validation;
- Python strict schema and result construction;
- restart-prefix validation;
- transcript rebuild where relevant;
- compatibility tests.

Do not silently add a field under the same strict format number.

### 18.7 Add future VAD boundary refinement

The current worker-side VAD is an accept/reject presence gate and deliberately
does not alter ranges. If later evidence justifies boundary adjustment or
splitting, implement `RangeRefiner` rather than bypassing the segment-derived
candidate pipeline. Preserve:

- per-user aligned sample ranges;
- global deterministic ordering;
- source bounds.

Do not call archived scripts from the application.

### 18.8 Add future live transcription

The intended seam is a separate consumer of Songbird's real-time playout (or a
latency-bounded follower of the journals), never the archival path:

```text
real-time user PCM
    -> utterance assembler
    -> chronological queue
    -> persistent Python worker
    -> structured running transcript
```

Its deadlines and losses must not affect packet/event authority, routine FLAC,
stable user identity, or the retained structured transcript contract. Live facilitation or
domain-specific assistance is a later consumer of structured output, not a
reason to filter the master record.

## 19. Testing and verification

Tests live beside Rust modules under `#[cfg(test)]`; Python worker tests live in
`workers/parakeet/tests/`.

Prefer focused checks during development:

```sh
cargo test config::tests
cargo test identity::tests
cargo test reconstruction::tests
cargo test live_flac::tests
cargo test packet_repair::tests
cargo test capture::tests
cargo test transcription::tests
cargo test orchestration::tests
cargo test retranscription::tests
cargo test participant_policy::tests
cargo check
cargo fmt --all --check
git diff --check
```

Run Python worker tests without loading a real model:

```sh
./.venv/bin/python -m unittest discover \
  -s workers/parakeet/tests -p 'test_*.py'
```

Windows PowerShell:

```powershell
.\.venv\Scripts\python.exe -m unittest discover `
  -s workers\parakeet\tests -p "test_*.py"
```

The worker tests use fake models/range extractors and deliberately small local
audio. The same discovery command includes the diagnostic replay tests, which
substitute model, VAD, audio, and range collaborators. Unit tests must not
install dependencies, contact Discord, download a model, invoke CUDA, or mutate
real recordings.

When Flake8 is installed in the development environment, check the complete
worker surface with:

```sh
./.venv/bin/python -m flake8 \
  workers/parakeet/transcription_worker.py \
  workers/parakeet/diagnose_ranges.py \
  workers/parakeet/tests
```

Live Discord and GPU acceptance are separate operator-run checks. Useful live
evidence includes queue drops/high-water, SSRC mapping timing, track growth,
shutdown disposition, FLAC playback, model load, and final transcript quality.

Passing tests establish the exercised behaviour. They do not replace review of
authority, failure, shutdown, or recovery semantics.

## 20. Code style and review landmarks

Comments should explain boundaries, ownership, invariants, failure semantics,
persistent formats, and non-obvious reasoning. Avoid narrating self-explanatory
syntax.

When reviewing a change, ask:

- Which artefact is authoritative?
- Can this work block a callback or the authoritative consumer?
- Is every queue bounded, observable, and failure-defined?
- Is user identity proven rather than guessed?
- Can a stale command overwrite newer session authority?
- Does a filename claim more health than was durably established?
- Can a crash repeat a destructive rewind or publish an impossible state?
- Are historical evidence and current blocking faults kept distinct?
- Does the change preserve deterministic replay and ordering?
- Are persistent compatibility and path containment explicit?

## 21. Legacy implementation

`archive/legacy-pipeline/` preserves the former Discord.js/Python stack,
including its detailed pipeline document. It is not imported, executed, or
installed by the current application.

The archive remains valuable as historical evidence. Historical filtering and
rescue behaviour is not part of the active transcription pipeline; current
code must implement approved behaviour through present interfaces rather than
creating runtime dependencies on the archive.

## 22. Deliberate current boundaries

The following are extension points, not partially hidden features:

- `vad_enabled` controls a post-extraction speech-presence gate; the current
  range refiner remains a no-op and published ranges are unchanged;
- transcription begins after recording, not live;
- one Python worker handles one session;
- work items are decoded independently without previous item text;
- the master transcript performs no relevance filtering;
- there is no automated report, minutes, or live-assistance stage;
- transcription is local; cloud processing, Runpod, and deployment to Mort are
  outside the current application boundary;
- diagnostic WAV and SSRC-keyed export remain separate from routine user FLAC;
- Songbird real-time playout is journalled but has no consumer yet; it is the
  intended seam for live assistance and must stay out of the archival path;
- automatic recording recovery and automatic transcription retry are forbidden.

Build new functionality onto the existing authority and fan-out contracts. Do
not make routine output faster or more convenient by weakening the evidence
needed to know whether a session is complete.
