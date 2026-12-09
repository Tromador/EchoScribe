//! Packet-authoritative reconstruction of routine Discord-user tracks.
//!
//! The packet and event journals are the recording authority. This module is
//! the single implementation that turns them into aligned per-user PCM, used
//! by incremental live recording, operator recovery, historical repair and
//! work-item activity. It is a deterministic function of the journal contents
//! and explicit settings, so live and offline runs over the same evidence
//! produce identical PCM and sample positions.
//!
//! Algorithm 2 keeps ordering and decoder state per mapped transport lifetime.
//! Within a lifetime, extended RTP sequence orders packets. Per-user placement
//! orders native runs by disconnect generation and arrival-derived sample anchor;
//! lifetime order breaks ties. A reordered head can borrow a contiguous
//! successor's arrival, projected backwards by the native RTP sample distance.
//! Incremental output lags session-wide journal progress by one second. A packet
//! preceding committed output requests a complete-input pass for its user.
//! Both passes use the same scheduler, decoder and placement code.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{File, OpenOptions},
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, BufRead, BufReader, BufWriter, Seek, SeekFrom},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, anyhow, bail};
use flac_codec::encode::{FlacSampleWriter, Options};
use opus2::{Channels, Decoder};

use crate::{
    artifacts::TRACK_DIRECTORY_NAME,
    diagnostics::{CHANNELS, SAMPLE_RATE},
    identity::PacketAttribution,
    journal::{self, PacketRecord, ReadRecord},
    participants::ParticipantContext,
    session::{JournalCutoff, SessionEvent, SessionFiles},
    track_manifest::{
        ATTRIBUTION_ARRIVAL_TIME, ATTRIBUTION_EVENT_ORDER, RECONSTRUCTION_SOURCE,
        ReconstructionProvenance, SsrcAttribution, TrackDescription, TrackReconstruction,
        TrackState,
    },
};

pub(crate) const ALGORITHM_VERSION: u16 = 2;
/// Six times the worst reordering observed across the recorded corpus.
pub(crate) const REORDER_WINDOW_NANOS: u64 = 1_000_000_000;
const MAX_OPUS_FRAME_SAMPLES: usize = 5_760;
const RECENT_RELEASED_SEQUENCES: usize = 4_096;
const BITS_PER_SAMPLE: u32 = 16;
const SILENCE_BLOCK: [i32; 4_096] = [0; 4_096];
const NANOS_PER_SECOND: u128 = 1_000_000_000;
const PACKET_JOURNAL_HEADER_LENGTH: u64 = 12;
// Extended sequence/timestamp origins leave room for earlier reordered values.
const SEQUENCE_ORIGIN: u64 = 1 << 40;
const TIMESTAMP_ORIGIN: u64 = 1 << 56;

/// Explicit multiplier applied to journal arrival times when anchoring runs.
/// Routine recording uses 1/1. Historical repair may use a ratio justified by
/// that recording's own evidence; it is persisted as provenance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ArrivalClock {
    numerator: u32,
    denominator: u32,
}

impl ArrivalClock {
    pub(crate) const UNITY: Self = Self {
        numerator: 1,
        denominator: 1,
    };

    pub(crate) fn new(numerator: u32, denominator: u32) -> Result<Self> {
        // Reject values which cannot describe a plausible capture clock.
        if numerator == 0
            || denominator == 0
            || u64::from(numerator) * 2 < u64::from(denominator)
            || u64::from(numerator) > u64::from(denominator) * 2
        {
            bail!("arrival clock scale {numerator}/{denominator} must lie between 1/2 and 2");
        }
        Ok(Self {
            numerator,
            denominator,
        })
    }

    /// Parse `N/D` (or a bare integer) as an exact rational scale.
    pub(crate) fn parse(value: &str) -> Result<Self> {
        let (numerator, denominator) = value.split_once('/').unwrap_or((value, "1"));
        let parse = |part: &str| {
            part.trim()
                .parse::<u32>()
                .map_err(|_| anyhow!("arrival clock scale {value:?} must be N/D with integers"))
        };
        Self::new(parse(numerator)?, parse(denominator)?)
    }

    pub(crate) fn numerator(self) -> u32 {
        self.numerator
    }

    pub(crate) fn denominator(self) -> u32 {
        self.denominator
    }

    /// Nearest 48 kHz sample position for a scaled arrival time.
    pub(crate) fn sample_position(self, arrival_nanos: u64) -> u64 {
        let scaled =
            u128::from(arrival_nanos) * u128::from(self.numerator) * u128::from(SAMPLE_RATE);
        let divisor = u128::from(self.denominator) * NANOS_PER_SECOND;
        u64::try_from((scaled + divisor / 2) / divisor).unwrap_or(u64::MAX)
    }
}

/// Destination for one user's reconstructed PCM.
pub(crate) trait PcmSink: Send {
    fn write_silence(&mut self, samples: u64) -> io::Result<()>;
    fn write_pcm(&mut self, samples: &[i16]) -> io::Result<()>;
    fn finish(self: Box<Self>) -> io::Result<()>;
}

/// Creates the sink for a user on first placement; `None` means the user's
/// timing is computed but no audio is written (selected recovery).
pub(crate) type SinkFactory = Box<dyn FnMut(u64) -> io::Result<Option<Box<dyn PcmSink>>> + Send>;

/// Paths belong to the caller's unpublished staging area. On corrective replay
/// a second open may replace only a file successfully created by this factory.
pub(crate) fn flac_sinks(
    path_for: impl Fn(u64) -> Option<PathBuf> + Send + 'static,
) -> SinkFactory {
    let mut created = BTreeSet::new();
    Box::new(move |user| {
        let Some(path) = path_for(user) else {
            return Ok(None);
        };
        let mut options = Options::default();
        if created.contains(&user) {
            options = options.overwrite();
        }
        let sink = FlacSink::create(&path, options)?;
        created.insert(user);
        Ok(Some(Box::new(sink)))
    })
}

/// Mono 48 kHz 16-bit FLAC written incrementally, synchronised on finish.
struct FlacSink {
    writer: FlacSampleWriter<BufWriter<File>>,
    path: PathBuf,
    buffer: Vec<i32>,
}

impl FlacSink {
    fn create(path: &Path, options: Options) -> io::Result<Self> {
        let writer = FlacSampleWriter::create(
            path,
            options,
            SAMPLE_RATE,
            BITS_PER_SAMPLE,
            CHANNELS as u8,
            None,
        )
        .map_err(io::Error::other)?;
        Ok(Self {
            writer,
            path: path.to_path_buf(),
            buffer: Vec::with_capacity(MAX_OPUS_FRAME_SAMPLES),
        })
    }
}

impl PcmSink for FlacSink {
    fn write_silence(&mut self, mut samples: u64) -> io::Result<()> {
        while samples > 0 {
            let length = samples.min(SILENCE_BLOCK.len() as u64) as usize;
            self.writer
                .write(&SILENCE_BLOCK[..length])
                .map_err(io::Error::other)?;
            samples -= length as u64;
        }
        Ok(())
    }

    fn write_pcm(&mut self, samples: &[i16]) -> io::Result<()> {
        self.buffer.clear();
        self.buffer
            .extend(samples.iter().map(|sample| i32::from(*sample)));
        self.writer.write(&self.buffer).map_err(io::Error::other)
    }

    fn finish(self: Box<Self>) -> io::Result<()> {
        let path = self.path.clone();
        self.writer.finalize().map_err(io::Error::other)?;
        OpenOptions::new().write(true).open(path)?.sync_all()
    }
}

/// Explicit inputs which, with the journals, determine the result.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReconstructionSettings {
    pub(crate) clock: ArrivalClock,
    pub(crate) packet_journal_format: u16,
}

/// Result for one Discord user.
pub(crate) struct TrackOutcome {
    pub(crate) discord_user_id: u64,
    pub(crate) display_name: String,
    pub(crate) source_ssrcs: Vec<u32>,
    pub(crate) length_samples: u64,
    pub(crate) reconstruction: TrackReconstruction,
    /// A sink was created, written and finished successfully.
    pub(crate) written: bool,
    /// A sink failed; its partial output must not be treated as complete.
    pub(crate) failure: Option<String>,
}

impl TrackOutcome {
    pub(crate) fn no_decodable_audio(&self) -> bool {
        self.failure.is_none()
            && self.reconstruction.packets > 0
            && self.reconstruction.invalid_packets == self.reconstruction.packets
    }
}

pub(crate) struct ReconstructionOutcome {
    needs_replay: BTreeSet<u64>,
    pub(crate) provenance: ReconstructionProvenance,
    pub(crate) tracks: Vec<TrackOutcome>,
    /// Packets which never received positive mapping evidence, by SSRC.
    pub(crate) unattributed: Vec<(u32, u64)>,
}

impl ReconstructionOutcome {
    pub(crate) fn unattributed_description(&self) -> Option<String> {
        (!self.unattributed.is_empty()).then(|| {
            self.unattributed
                .iter()
                .map(|(ssrc, packets)| format!("SSRC {ssrc} ({packets} packets)"))
                .collect::<Vec<_>>()
                .join(", ")
        })
    }
}

struct BufferedPacket {
    discord_user_id: u64,
    record: PacketRecord,
    extended_timestamp: u64,
    fingerprint: u64,
    // Only successors already observed at insertion can have beaten this packet to capture.
    highest_seen: u64,
    beyond_window: bool,
}

/// Capture evidence used to place the first sample of a contiguous run.
#[derive(Clone, Copy)]
struct RunAnchor {
    sample: u64,
    timestamp: u64,
    highest_seen: u64,
    earliest_arrival: u64,
}

impl RunAnchor {
    fn observe_successor(&mut self, seq: u64, packet: &BufferedPacket, clock: ArrivalClock) {
        let arrival = packet.record.arrival_nanos_since_session_start;
        if seq <= self.highest_seen && arrival < self.earliest_arrival {
            self.earliest_arrival = arrival;
            self.sample = clock
                .sample_position(arrival)
                .saturating_sub(packet.extended_timestamp - self.timestamp);
        }
    }
}

/// Media ordering and decoder state for a single transport lifetime.
struct Stream {
    decoder: Decoder,
    highest_sequence: Option<u64>,
    reference_timestamp: Option<u64>,
    next_release: Option<u64>,
    owner: u64,
    generation: u64,
    // Previous decoded packet's expected successor and this run's ordering anchor.
    continuation: Option<(u64, u64)>,
    last_order_sample: u64,
    anchor: Option<RunAnchor>,
    buffer: BTreeMap<u64, BufferedPacket>,
    released: HashMap<u64, u64>,
    released_order: VecDeque<u64>,
}

// Disconnect generation, run anchor, transport lifetime. A contiguous native run is
// indivisible when competing transports overlap on the same user track.
type RunOrder = (u64, u64, u64);

impl Stream {
    fn new(owner: u64, generation: u64) -> Result<Self> {
        Ok(Self {
            decoder: Decoder::new(SAMPLE_RATE, Channels::Mono)
                .context("failed to create Opus decoder")?,
            highest_sequence: None,
            reference_timestamp: None,
            next_release: None,
            owner,
            generation,
            continuation: None,
            last_order_sample: 0,
            anchor: None,
            buffer: BTreeMap::new(),
            released: HashMap::new(),
            released_order: VecDeque::new(),
        })
    }

    /// Unwrap 16-bit sequence and 32-bit timestamp values relative to the
    /// stream so far, so wrap-around is ordinary forward progression.
    fn extend(&mut self, sequence: u16, timestamp: u32) -> Result<(u64, u64)> {
        let extended_sequence = match self.highest_sequence {
            None => SEQUENCE_ORIGIN + u64::from(sequence),
            Some(highest) => {
                let delta = i64::from(sequence.wrapping_sub(highest as u16) as i16);
                highest
                    .checked_add_signed(delta)
                    .ok_or_else(|| anyhow!("RTP sequence extension underflow"))?
            }
        };
        let extended_timestamp = match self.reference_timestamp {
            None => TIMESTAMP_ORIGIN + u64::from(timestamp),
            Some(reference) => {
                let delta = i64::from(timestamp.wrapping_sub(reference as u32) as i32);
                reference
                    .checked_add_signed(delta)
                    .ok_or_else(|| anyhow!("RTP timestamp extension underflow"))?
            }
        };
        self.highest_sequence = Some(
            self.highest_sequence
                .map_or(extended_sequence, |highest| highest.max(extended_sequence)),
        );
        self.reference_timestamp = Some(extended_timestamp);
        Ok((extended_sequence, extended_timestamp))
    }

    fn push(&mut self, record: PacketRecord) -> Result<Admission> {
        let (sequence, extended_timestamp) = self.extend(record.sequence, record.timestamp)?;
        let fingerprint = fingerprint(&record);
        if let Some(existing) = self.buffer.get(&sequence) {
            if existing.record.packet == record.packet
                && existing.record.payload_start == record.payload_start
                && existing.record.payload_end == record.payload_end
            {
                return Ok(Admission::Duplicate);
            }
            bail!(
                "conflicting packets share SSRC {} sequence {}",
                record.ssrc,
                record.sequence
            );
        }
        if self.next_release.is_some_and(|next| sequence < next) {
            return match self.released.get(&sequence) {
                Some(previous) if *previous == fingerprint => Ok(Admission::Duplicate),
                Some(_) => bail!(
                    "conflicting packets share SSRC {} sequence {}",
                    record.ssrc,
                    record.sequence
                ),
                None => Ok(Admission::Replay),
            };
        }
        self.buffer.insert(
            sequence,
            BufferedPacket {
                discord_user_id: self.owner,
                record,
                extended_timestamp,
                fingerprint,
                highest_seen: self.highest_sequence.unwrap(),
                beyond_window: false,
            },
        );
        Ok(Admission::Buffered)
    }

    fn head(&self, clock: ArrivalClock, lifetime: u64) -> Option<(RunOrder, RunAnchor, bool)> {
        let (&sequence, packet) = self.buffer.first_key_value()?;
        let continues = self.continuation == Some((sequence, packet.extended_timestamp));
        let anchor = if continues {
            self.anchor.expect("a decoded predecessor has a run anchor")
        } else {
            self.anchor(sequence, packet, clock)
        };
        Some((
            (
                self.generation,
                self.last_order_sample.max(anchor.sample),
                lifetime,
            ),
            anchor,
            continues,
        ))
    }

    // If the head arrived after a contiguous successor, project that successor's
    // arrival back onto the head in native samples. Never bridge a media gap.
    fn anchor(&self, sequence: u64, head: &BufferedPacket, clock: ArrivalClock) -> RunAnchor {
        let arrival = head.record.arrival_nanos_since_session_start;
        let mut anchor = RunAnchor {
            sample: clock.sample_position(arrival),
            timestamp: head.extended_timestamp,
            highest_seen: head.highest_seen,
            earliest_arrival: arrival,
        };
        let mut previous = head;
        for next_seq in sequence + 1..=head.highest_seen {
            let Some(next) = self.buffer.get(&next_seq) else {
                break;
            };
            let Some(samples) = previous
                .record
                .opus_payload()
                .filter(|p| !p.is_empty())
                .and_then(|p| self.decoder.get_nb_samples(p).ok())
            else {
                break;
            };
            if next.extended_timestamp != previous.extended_timestamp + samples as u64 {
                break;
            }
            anchor.observe_successor(next_seq, next, clock);
            previous = next;
        }
        anchor
    }

    fn remember(&mut self, sequence: u64, fingerprint: u64) {
        if self.released_order.len() == RECENT_RELEASED_SEQUENCES {
            if let Some(expired) = self.released_order.pop_front() {
                self.released.remove(&expired);
            }
        }
        self.released_order.push_back(sequence);
        self.released.insert(sequence, fingerprint);
    }

    /// Decode with this SSRC's decoder. An empty payload is never passed to
    /// Opus, because libopus would synthesise loss concealment from it.
    fn decode<'a>(&mut self, record: &PacketRecord, pcm: &'a mut [i16]) -> Option<&'a [i16]> {
        let payload = record
            .opus_payload()
            .filter(|payload| !payload.is_empty())?;
        match self.decoder.decode(payload, pcm, false) {
            Ok(samples) if samples > 0 => Some(&pcm[..samples]),
            _ => None,
        }
    }
}

enum Admission {
    Buffered,
    Duplicate,
    Replay,
}

fn fingerprint(record: &PacketRecord) -> u64 {
    let mut hasher = DefaultHasher::new();
    record.packet.hash(&mut hasher);
    record.payload_start.hash(&mut hasher);
    record.payload_end.hash(&mut hasher);
    hasher.finish()
}

/// Placement state and output for one user's track.
struct UserTrack {
    sink: Option<Box<dyn PcmSink>>,
    sink_requested: bool,
    failure: Option<String>,
    write_end: u64,
    /// Ordering key of the last packet committed for this user.
    last_order: Option<RunOrder>,
    stats: TrackReconstruction,
    ssrcs: BTreeSet<u32>,
}

impl UserTrack {
    fn new() -> Self {
        Self {
            sink: None,
            sink_requested: false,
            failure: None,
            write_end: 0,
            last_order: None,
            stats: TrackReconstruction {
                complete_ordering: false,
                packets: 0,
                decoded_packets: 0,
                invalid_packets: 0,
                late_packets: 0,
                decoded_samples: 0,
                delayed_runs: 0,
                delayed_samples: 0,
                segments: Vec::new(),
            },
            ssrcs: BTreeSet::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn place(
        &mut self,
        discord_user_id: u64,
        anchor: u64,
        continues: bool,
        record: &PacketRecord,
        decoded: Option<&[i16]>,
        sinks: &mut Option<SinkFactory>,
    ) {
        self.stats.packets += 1;
        self.ssrcs.insert(record.ssrc);
        let Some(pcm) = decoded else {
            self.stats.invalid_packets += 1;
            return;
        };
        let samples = pcm.len() as u64;
        self.stats.decoded_packets += 1;
        self.stats.decoded_samples += samples;
        let start = if continues {
            self.stats
                .segments
                .last_mut()
                .expect("a continued run has a segment")[1] += samples;
            self.write_end
        } else {
            if anchor < self.write_end {
                self.stats.delayed_runs += 1;
                self.stats.delayed_samples += self.write_end - anchor;
            }
            let start = anchor.max(self.write_end);
            self.stats.segments.push([start, start + samples]);
            start
        };

        if !self.sink_requested {
            self.sink_requested = true;
            if let Some(factory) = sinks.as_mut() {
                match factory(discord_user_id) {
                    Ok(sink) => self.sink = sink,
                    Err(error) => self.failure = Some(format!("failed to create track: {error}")),
                }
            }
        }
        if let Some(sink) = self.sink.as_mut() {
            let result = sink
                .write_silence(start - self.write_end)
                .and_then(|()| sink.write_pcm(pcm));
            if let Err(error) = result {
                // The writer is abandoned; timing continues so the outcome
                // still describes the authoritative evidence.
                self.failure = Some(format!("track write failed: {error}"));
                self.sink = None;
            }
        }
        self.write_end = start + samples;
    }
}

/// Streaming reconstruction engine. Feed it the canonical journal order via
/// `JournalCursor`, then call `finish`.
pub(crate) struct Reconstructor {
    settings: ReconstructionSettings,
    decode: bool,
    sinks: Option<SinkFactory>,
    attribution: PacketAttribution<PacketRecord>,
    streams: BTreeMap<u64, Stream>,
    lifetimes: HashMap<u32, (u64, u64)>,
    generations: HashMap<u64, u64>,
    next_lifetime: u64,
    frontier: u64,
    needs_replay: BTreeSet<u64>,
    complete_users: Option<BTreeSet<u64>>,
    users: BTreeMap<u64, UserTrack>,
    ssrc_counts: BTreeMap<(u32, u64), (u64, u64)>,
    packet_records: u64,
    duplicate_packets: u64,
    pcm: Vec<i16>,
}

impl Reconstructor {
    /// Decode, place and (via `sinks`) write every attributed packet.
    pub(crate) fn new(settings: ReconstructionSettings, sinks: Option<SinkFactory>) -> Self {
        Self::with_mode(settings, true, sinks)
    }

    /// Attribution and packet accounting only; no decoding or placement.
    pub(crate) fn attribution_only(settings: ReconstructionSettings) -> Self {
        Self::with_mode(settings, false, None)
    }

    fn with_mode(
        settings: ReconstructionSettings,
        decode: bool,
        sinks: Option<SinkFactory>,
    ) -> Self {
        Self {
            settings,
            decode,
            sinks,
            attribution: PacketAttribution::default(),
            streams: BTreeMap::new(),
            users: BTreeMap::new(),
            ssrc_counts: BTreeMap::new(),
            packet_records: 0,
            duplicate_packets: 0,
            pcm: vec![0; MAX_OPUS_FRAME_SAMPLES],
            lifetimes: HashMap::new(),
            generations: HashMap::new(),
            next_lifetime: 0,
            frontier: 0,
            needs_replay: BTreeSet::new(),
            complete_users: None,
        }
    }

    pub(crate) fn observe_event(&mut self, event: &SessionEvent) -> Result<()> {
        match event {
            SessionEvent::SpeakerMapping {
                ssrc,
                user_id: Some(user),
                ..
            } => {
                let owner = user.parse::<u64>()?;
                if self.attribution.current_owner(*ssrc) != Some(owner) {
                    // Close the old lifetime without forcing its packets onto any track.
                    self.next_lifetime += 1;
                    let generation = self.generations.get(&owner).copied().unwrap_or(0);
                    self.lifetimes
                        .insert(*ssrc, (self.next_lifetime, generation));
                }
            }
            SessionEvent::UserDisconnected { user_id, .. } => {
                *self.generations.entry(user_id.parse()?).or_default() += 1;
            }
            _ => {}
        }
        for (discord_user_id, record) in self.attribution.observe_event(event)? {
            self.route(discord_user_id, record, true)?;
        }
        Ok(())
    }

    pub(crate) fn observe_packet(&mut self, record: PacketRecord) -> Result<()> {
        validate_rtp_identity(&record)?;
        self.packet_records += 1;
        let ssrc = record.ssrc;
        let arrival = record.arrival_nanos_since_session_start;
        self.frontier = self.frontier.max(arrival);
        if let Some((discord_user_id, record)) = self.attribution.attribute(ssrc, arrival, record) {
            self.route(discord_user_id, record, false)?;
        }
        self.release_ready(false)?;
        Ok(())
    }

    /// Users with attributed packets so far.
    pub(crate) fn observed_users(&self) -> impl Iterator<Item = u64> + '_ {
        self.ssrc_counts.keys().map(|(_, user)| *user)
    }

    fn route(&mut self, discord_user_id: u64, record: PacketRecord, held: bool) -> Result<()> {
        let counts = self
            .ssrc_counts
            .entry((record.ssrc, discord_user_id))
            .or_default();
        counts.0 += 1;
        counts.1 += u64::from(held);
        if !self.decode
            || self.needs_replay.contains(&discord_user_id)
            || self
                .complete_users
                .as_ref()
                .is_some_and(|users| !users.contains(&discord_user_id))
        {
            return Ok(());
        }
        let ssrc = record.ssrc;
        let &(lifetime, generation) = self
            .lifetimes
            .get(&ssrc)
            .context("attributed packet without transport lifetime")?;
        if let std::collections::btree_map::Entry::Vacant(entry) = self.streams.entry(lifetime) {
            entry.insert(Stream::new(discord_user_id, generation)?);
        }
        match self.streams.get_mut(&lifetime).unwrap().push(record)? {
            Admission::Duplicate => {
                self.duplicate_packets += 1;
                counts.0 -= 1;
                counts.1 -= u64::from(held);
            }
            Admission::Replay => {
                self.needs_replay.insert(discord_user_id);
            }
            Admission::Buffered => {}
        }
        Ok(())
    }

    fn release_ready(&mut self, drain: bool) -> Result<()> {
        if !drain && self.complete_users.is_some() {
            return Ok(());
        }
        loop {
            // An eligible head must also be the earliest buffered run for its
            // user. A younger head can hold up that user without stalling others.
            let mut first_by_user = BTreeMap::new();
            for (&id, stream) in &self.streams {
                let Some((order, anchor, continues)) = stream.head(self.settings.clock, id) else {
                    continue;
                };
                let arrival = stream
                    .buffer
                    .first_key_value()
                    .unwrap()
                    .1
                    .record
                    .arrival_nanos_since_session_start;
                let candidate = (order, anchor, continues, arrival);
                let first = first_by_user.entry(stream.owner).or_insert(candidate);
                if order < first.0 {
                    *first = candidate;
                }
            }
            let next = first_by_user
                .into_values()
                .filter(|(_, _, _, arrival)| {
                    drain || self.frontier >= arrival.saturating_add(REORDER_WINDOW_NANOS)
                })
                .map(|(order, anchor, continues, _)| (order, anchor, continues))
                .min_by_key(|(order, _, _)| *order);
            let Some((order, mut anchor, continues)) = next else {
                break;
            };
            let stream = self.streams.get_mut(&order.2).unwrap();
            let (seq, item) = stream.buffer.pop_first().unwrap();
            let user = item.discord_user_id;
            let track = self.users.entry(user).or_insert_with(UserTrack::new);
            // A late gap fill can prove continuity back to an earlier-arriving
            // successor even when every append so far followed sender sequence.
            let committed_sample = anchor.sample;
            if continues {
                anchor.observe_successor(seq, &item, self.settings.clock);
            }
            if anchor.sample != committed_sample
                || track.last_order.is_some_and(|prior| order < prior)
            {
                self.needs_replay.insert(user);
            }
            if self.needs_replay.contains(&user) {
                continue;
            }
            stream.next_release = Some(seq + 1);
            stream.remember(seq, item.fingerprint);
            stream.last_order_sample = order.1;
            stream.anchor = Some(anchor);
            let decoded = stream.decode(&item.record, &mut self.pcm);
            stream.continuation =
                decoded.map(|pcm| (seq + 1, item.extended_timestamp + pcm.len() as u64));
            track.stats.late_packets += u64::from(item.beyond_window && decoded.is_some());
            let contiguous = continues && track.last_order == Some(order);
            track.place(
                user,
                anchor.sample,
                contiguous,
                &item.record,
                decoded,
                &mut self.sinks,
            );
            track.last_order = Some(order);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<ReconstructionOutcome> {
        if self.complete_users.is_some() {
            for stream in self.streams.values_mut() {
                let mut earliest_successor = u64::MAX;
                for packet in stream.buffer.values_mut().rev() {
                    let arrival = packet.record.arrival_nanos_since_session_start;
                    packet.beyond_window =
                        arrival.saturating_sub(earliest_successor) >= REORDER_WINDOW_NANOS;
                    earliest_successor = earliest_successor.min(arrival);
                }
            }
        }
        self.release_ready(true)?;
        let Self {
            settings,
            attribution,
            mut users,
            ssrc_counts,
            packet_records,
            duplicate_packets,
            ..
        } = self;
        let mut tracks = Vec::new();
        let attributed_users = ssrc_counts
            .iter()
            .filter(|(_, (packets, _))| *packets > 0)
            .map(|((_, user), _)| *user)
            .collect::<BTreeSet<_>>();
        for discord_user_id in attributed_users {
            let mut track = users
                .remove(&discord_user_id)
                .unwrap_or_else(UserTrack::new);
            track.stats.complete_ordering = self
                .complete_users
                .as_ref()
                .is_some_and(|users| users.contains(&discord_user_id));
            let mut written = false;
            if let Some(sink) = track.sink.take() {
                match sink.finish() {
                    Ok(()) => written = track.failure.is_none(),
                    Err(error) => {
                        track.failure = Some(format!("failed to finalise track: {error}"))
                    }
                }
            }
            let source_ssrcs = if track.ssrcs.is_empty() {
                // Attribution-only mode: report SSRCs from accounting.
                ssrc_counts
                    .keys()
                    .filter(|(_, user)| *user == discord_user_id)
                    .map(|(ssrc, _)| *ssrc)
                    .collect()
            } else {
                track.ssrcs.iter().copied().collect()
            };
            tracks.push(TrackOutcome {
                discord_user_id,
                display_name: attribution.display_name(discord_user_id),
                source_ssrcs,
                length_samples: if track.failure.is_some() {
                    // An abandoned or unfinalised encoder may still have held buffered PCM.
                    0
                } else {
                    track.write_end
                },
                reconstruction: track.stats,
                written,
                failure: track.failure,
            });
        }

        let unattributed = attribution
            .into_unattributed()
            .into_iter()
            .map(|(ssrc, packets)| (ssrc, packets.len() as u64))
            .collect();
        let provenance = ReconstructionProvenance {
            source: RECONSTRUCTION_SOURCE.to_owned(),
            algorithm: ALGORITHM_VERSION,
            packet_journal_format: settings.packet_journal_format,
            attribution: if settings.packet_journal_format == journal::LEGACY_FORMAT_VERSION {
                ATTRIBUTION_ARRIVAL_TIME
            } else {
                ATTRIBUTION_EVENT_ORDER
            }
            .to_owned(),
            arrival_clock_numerator: settings.clock.numerator(),
            arrival_clock_denominator: settings.clock.denominator(),
            reorder_window_nanos: REORDER_WINDOW_NANOS,
            packet_records,
            duplicate_packets,
            ssrcs: ssrc_counts
                .into_iter()
                .filter(|(_, (packets, _))| *packets > 0)
                .map(|((ssrc, user), (packets, held))| SsrcAttribution {
                    ssrc,
                    discord_user_id: user.to_string(),
                    packets,
                    held_for_identity: held,
                })
                .collect(),
        };
        Ok(ReconstructionOutcome {
            needs_replay: self.needs_replay,
            provenance,
            tracks,
            unattributed,
        })
    }
}

/// Journal metadata must agree with the retained RTP header.
fn validate_rtp_identity(record: &PacketRecord) -> Result<()> {
    let header = record.packet.get(..12).ok_or_else(|| {
        anyhow!(
            "journalled packet for SSRC {} is shorter than RTP",
            record.ssrc
        )
    })?;
    let embedded = (
        u32::from_be_bytes(header[8..12].try_into().expect("fixed slice")),
        u16::from_be_bytes(header[2..4].try_into().expect("fixed slice")),
        u32::from_be_bytes(header[4..8].try_into().expect("fixed slice")),
    );
    if header[0] >> 6 != 2 || embedded != (record.ssrc, record.sequence, record.timestamp) {
        bail!(
            "journalled RTP header {embedded:?} does not match packet metadata {:?}",
            (record.ssrc, record.sequence, record.timestamp)
        );
    }
    Ok(())
}

fn event_elapsed_nanos(event: &SessionEvent) -> u64 {
    match event {
        SessionEvent::SpeakerMapping { elapsed_nanos, .. }
        | SessionEvent::UserIdentity { elapsed_nanos, .. }
        | SessionEvent::UserDisconnected { elapsed_nanos, .. }
        | SessionEvent::UnresolvedSsrcAbandoned { elapsed_nanos, .. } => *elapsed_nanos,
    }
}

/// Merges the packet and event journals into the canonical order consumed by
/// `Reconstructor`, reading only complete records. It can follow journals
/// which are still being written: incomplete data is left for a later pump.
///
/// Format-2 packets carry the number of preceding events, reproducing the
/// capture consumer's exact order. Format-1 packets (historical) are ordered
/// after every event whose timestamp does not exceed their arrival time.
pub(crate) struct JournalCursor {
    packets: BufReader<File>,
    packet_format: u16,
    packet_offset: u64,
    pending_packet: Option<PacketRecord>,
    events: BufReader<File>,
    event_line: Vec<u8>,
    events_applied: u64,
    peeked_event: Option<SessionEvent>,
    cutoff: Option<JournalCutoff>,
    finished: bool,
}

impl JournalCursor {
    pub(crate) fn open(packets_path: &Path, events_path: &Path) -> Result<Self> {
        let file = File::open(packets_path)
            .with_context(|| format!("failed to open packet journal {}", packets_path.display()))?;
        let mut packets = BufReader::with_capacity(1 << 20, file);
        let packet_format = journal::read_file_header(&mut packets).with_context(|| {
            format!(
                "invalid packet journal header in {}",
                packets_path.display()
            )
        })?;
        let events =
            BufReader::new(File::open(events_path).with_context(|| {
                format!("failed to open event journal {}", events_path.display())
            })?);
        Ok(Self {
            packets,
            packet_format,
            packet_offset: PACKET_JOURNAL_HEADER_LENGTH,
            pending_packet: None,
            events,
            event_line: Vec::new(),
            events_applied: 0,
            peeked_event: None,
            cutoff: None,
            finished: false,
        })
    }

    pub(crate) fn packet_format(&self) -> u16 {
        self.packet_format
    }

    /// Bytes of the packet journal consumed so far.
    pub(crate) fn packet_offset(&self) -> u64 {
        self.packet_offset
    }

    /// Feed every currently available record. `complete` asserts that the
    /// journals will not grow, turning incomplete data into an error. Returns
    /// the number of packets fed and whether the journals are exhausted.
    pub(crate) fn pump(
        &mut self,
        engine: &mut Reconstructor,
        complete: bool,
    ) -> Result<(u64, bool)> {
        let mut fed = 0;
        if self.finished {
            return Ok((0, true));
        }
        loop {
            if self.pending_packet.is_none() {
                let record = if self
                    .cutoff
                    .is_some_and(|c| c.packet_bytes == self.packet_offset)
                {
                    ReadRecord::EndOfFile
                } else {
                    journal::read_record(&mut self.packets, self.packet_format)
                        .context("invalid packet journal record")?
                };
                match record {
                    ReadRecord::Record(record) => {
                        self.packet_offset +=
                            journal::encoded_record_length(self.packet_format, &record);
                        if self
                            .cutoff
                            .is_some_and(|c| self.packet_offset > c.packet_bytes)
                        {
                            bail!("packet crosses persisted journal cutoff");
                        }
                        self.pending_packet = Some(record);
                    }
                    ReadRecord::EndOfFile if complete => {
                        while let Some(event) = self.next_event(true)? {
                            engine.observe_event(&event)?;
                        }
                        if self.cutoff.is_some_and(|c| {
                            c.packet_bytes != self.packet_offset || c.events != self.events_applied
                        }) {
                            bail!("journals end before the persisted cutoff");
                        }
                        self.finished = true;
                        return Ok((fed, true));
                    }
                    ReadRecord::TruncatedTail if complete => {
                        bail!("packet journal ends with a truncated record");
                    }
                    ReadRecord::EndOfFile | ReadRecord::TruncatedTail => {
                        // Rewind any partial record for a later attempt.
                        self.packets.seek(SeekFrom::Start(self.packet_offset))?;
                        return Ok((fed, false));
                    }
                }
            }
            let record = self.pending_packet.as_ref().expect("packet is pending");
            match record.event_position {
                Some(position) => {
                    if position < self.events_applied {
                        bail!("packet event position regressed");
                    }
                    while self.events_applied < position {
                        match self.next_event(complete)? {
                            Some(event) => engine.observe_event(&event)?,
                            None if complete => bail!(
                                "packet references event position {position} beyond the {} \
                                 journalled events",
                                self.events_applied
                            ),
                            None => return Ok((fed, false)),
                        }
                    }
                }
                None => {
                    let arrival = record.arrival_nanos_since_session_start;
                    loop {
                        if self.peeked_event.is_none() {
                            self.peeked_event = self.next_event(complete)?;
                            if self.peeked_event.is_none() && !complete {
                                return Ok((fed, false));
                            }
                        }
                        match self.peeked_event.take() {
                            Some(event) if event_elapsed_nanos(&event) <= arrival => {
                                engine.observe_event(&event)?;
                            }
                            other => {
                                self.peeked_event = other;
                                break;
                            }
                        }
                    }
                }
            }
            engine.observe_packet(self.pending_packet.take().expect("packet is pending"))?;
            fed += 1;
        }
    }

    fn next_event(&mut self, complete: bool) -> Result<Option<SessionEvent>> {
        if let Some(event) = self.peeked_event.take() {
            return Ok(Some(event));
        }
        if self.cutoff.is_some_and(|c| c.events == self.events_applied) {
            return Ok(None);
        }
        self.events.read_until(b'\n', &mut self.event_line)?;
        if !self.event_line.ends_with(b"\n") {
            if complete && !self.event_line.is_empty() {
                bail!("event journal ends with a truncated record");
            }
            // Keep the partial line; the next read appends to it.
            return Ok(None);
        }
        let event = serde_json::from_slice::<SessionEvent>(
            &self.event_line[..self.event_line.len() - 1],
        )
        .with_context(|| format!("invalid event journal record {}", self.events_applied + 1))?;
        self.event_line.clear();
        self.events_applied += 1;
        Ok(Some(event))
    }
}

/// Describe one reconstructed user track for `tracks.json`. A reason makes
/// the track incomplete (`.flac.part`); otherwise it is the published `.flac`.
pub(crate) fn describe_track(
    track: &TrackOutcome,
    participants: &ParticipantContext,
    abandonment_reason: Option<String>,
) -> TrackDescription {
    let user = track.discord_user_id;
    let participant = participants.get(user);
    let state = if abandonment_reason.is_some() {
        TrackState::Incomplete
    } else if track.no_decodable_audio() {
        TrackState::NoDecodableAudio
    } else {
        TrackState::Complete
    };
    let path = match state {
        TrackState::NoDecodableAudio => String::new(),
        TrackState::Complete => format!("{TRACK_DIRECTORY_NAME}/user-{user}.flac"),
        TrackState::Incomplete => format!("{TRACK_DIRECTORY_NAME}/user-{user}.flac.part"),
    };
    let mut description = TrackDescription::new(
        user,
        track.display_name.clone(),
        participant.map_or_else(
            || participants.default_role().to_owned(),
            |participant| participant.role.clone(),
        ),
        participant.and_then(|participant| participant.character.clone()),
        path,
        state,
        track.length_samples,
        track.source_ssrcs.clone(),
        abandonment_reason,
    );
    if track.failure.is_none() {
        description.reconstruction = Some(track.reconstruction.clone());
    } else {
        description.last_contiguous_sample = None;
    }
    description
}

/// Retire previous derived files for a user whose journal supplies no audio.
pub(crate) fn remove_no_audio_files(directory: &Path, user: u64) -> io::Result<()> {
    for suffix in ["flac", "flac.part"] {
        match std::fs::remove_file(directory.join(format!("user-{user}.{suffix}"))) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    File::open(directory)?.sync_all()
}

/// Attribution and packet accounting over complete session journals,
/// without decoding: identifies every user and any unattributed SSRC.
pub(crate) fn scan_attribution(
    session_directory: &Path,
    files: &SessionFiles,
    clock: ArrivalClock,
) -> Result<ReconstructionOutcome> {
    reconstruct_session(
        session_directory,
        files,
        Reconstructor::attribution_only(ReconstructionSettings {
            clock,
            packet_journal_format: files.packets.format,
        }),
    )
}

/// Arrival-clock evidence from contiguous media, for justifying an explicit
/// historical repair scale. Read-only and independent of attribution.
pub(crate) struct ArrivalClockEvidence {
    /// Windows of 50 consecutive 20 ms packets with non-decreasing arrival.
    pub(crate) windows: usize,
    pub(crate) median_arrival_ms_per_20ms: Option<f64>,
    pub(crate) last_arrival_nanos: u64,
}

pub(crate) fn measure_arrival_clock(
    packets_path: &Path,
    cutoff: Option<JournalCutoff>,
) -> Result<ArrivalClockEvidence> {
    const WINDOW_STEPS: u32 = 50;
    let file = File::open(packets_path)
        .with_context(|| format!("failed to open packet journal {}", packets_path.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let format = journal::read_file_header(&mut reader)?;
    // Per SSRC: (previous arrival, sequence, timestamp, window start, steps).
    let mut streams = HashMap::<u32, (u64, u16, u32, u64, u32)>::new();
    let mut rates = Vec::new();
    let mut last_arrival_nanos = 0;
    let mut offset = PACKET_JOURNAL_HEADER_LENGTH;
    while cutoff.is_none_or(|c| offset < c.packet_bytes) {
        let record = match journal::read_record(&mut reader, format)? {
            ReadRecord::Record(record) => record,
            ReadRecord::EndOfFile => break,
            ReadRecord::TruncatedTail => bail!("packet journal ends with a truncated record"),
        };
        offset += journal::encoded_record_length(format, &record);
        let arrival = record.arrival_nanos_since_session_start;
        last_arrival_nanos = last_arrival_nanos.max(arrival);
        let state = streams.entry(record.ssrc).or_insert((
            arrival,
            record.sequence.wrapping_sub(1),
            0,
            arrival,
            0,
        ));
        let contiguous = record.sequence == state.1.wrapping_add(1)
            && record.timestamp == state.2.wrapping_add(960)
            && arrival >= state.0;
        if contiguous {
            state.4 += 1;
        } else {
            state.3 = arrival;
            state.4 = 0;
        }
        if state.4 == WINDOW_STEPS {
            rates.push((arrival - state.3) as f64 / (f64::from(WINDOW_STEPS) * 1e6));
            state.3 = arrival;
            state.4 = 0;
        }
        state.0 = arrival;
        state.1 = record.sequence;
        state.2 = record.timestamp;
    }
    rates.sort_by(f64::total_cmp);
    let median = (!rates.is_empty()).then(|| {
        let middle = rates.len() / 2;
        if rates.len() % 2 == 0 {
            (rates[middle - 1] + rates[middle]) / 2.0
        } else {
            rates[middle]
        }
    });
    Ok(ArrivalClockEvidence {
        windows: rates.len(),
        median_arrival_ms_per_20ms: median,
        last_arrival_nanos,
    })
}

/// Determine the mutually readable prefix once, under the recovery lease. A
/// torn suffix is expected here. Malformed complete records still fail replay.
pub(crate) fn interrupted_cutoff(directory: &Path, files: &SessionFiles) -> Result<JournalCutoff> {
    let mut cursor = JournalCursor::open(
        &directory.join(&files.packets.path),
        &directory.join(&files.events.path),
    )?;
    if cursor.packet_format != journal::FORMAT_VERSION {
        bail!("cutoff requires stamped packet records")
    }
    while cursor.next_event(false)?.is_some() {}
    let mut packet_bytes = PACKET_JOURNAL_HEADER_LENGTH;
    let mut previous = 0;
    while let ReadRecord::Record(record) =
        journal::read_record(&mut cursor.packets, cursor.packet_format)?
    {
        let position = record.event_position.context("missing event position")?;
        if position < previous {
            bail!("packet event position regressed");
        }
        if position > cursor.events_applied {
            break;
        }
        previous = position;
        packet_bytes += journal::encoded_record_length(cursor.packet_format, &record);
    }
    Ok(JournalCutoff {
        packet_bytes,
        events: cursor.events_applied,
    })
}

/// Reconstruct from complete session journals.
pub(crate) fn reconstruct_session(
    session_directory: &Path,
    files: &SessionFiles,
    mut engine: Reconstructor,
) -> Result<ReconstructionOutcome> {
    let mut cursor = JournalCursor::open(
        &session_directory.join(&files.packets.path),
        &session_directory.join(&files.events.path),
    )?;
    if cursor.packet_format() != files.packets.format {
        bail!(
            "packet journal format {} does not match session authority {}",
            cursor.packet_format(),
            files.packets.format
        );
    }
    cursor.cutoff = files.journal_cutoff;
    cursor.pump(&mut engine, true)?;
    finish_from_journals(
        engine,
        &session_directory.join(&files.packets.path),
        &session_directory.join(&files.events.path),
        files.journal_cutoff,
    )
}

/// Finish incremental sinks first. Reopening a sink for a flagged user replaces
/// only its unpublished output. All other tracks keep their incremental audio.
pub(crate) fn finish_from_journals(
    mut engine: Reconstructor,
    packets: &Path,
    events: &Path,
    cutoff: Option<JournalCutoff>,
) -> Result<ReconstructionOutcome> {
    engine.release_ready(true)?;
    let sinks = engine.sinks.take();
    let settings = engine.settings;
    let mut outcome = engine.finish()?;
    let users = std::mem::take(&mut outcome.needs_replay);
    if users.is_empty() {
        return Ok(outcome);
    }
    let mut complete = Reconstructor::new(settings, sinks);
    complete.complete_users = Some(users.clone());
    let mut cursor = JournalCursor::open(packets, events)?;
    cursor.cutoff = cutoff;
    cursor.pump(&mut complete, true)?;
    let repaired = complete.finish()?;
    if !repaired.needs_replay.is_empty() {
        bail!("ambiguous complete-journal media order");
    }
    outcome
        .tracks
        .retain(|t| !users.contains(&t.discord_user_id));
    outcome.tracks.extend(
        repaired
            .tracks
            .into_iter()
            .filter(|t| users.contains(&t.discord_user_id)),
    );
    outcome.tracks.sort_by_key(|t| t.discord_user_id);
    let stats = &mut outcome.provenance;
    stats
        .ssrcs
        .retain(|s| !users.contains(&s.discord_user_id.parse().unwrap()));
    stats.ssrcs.extend(
        repaired
            .provenance
            .ssrcs
            .into_iter()
            .filter(|s| users.contains(&s.discord_user_id.parse().unwrap())),
    );
    stats
        .ssrcs
        .sort_by_key(|s| (s.ssrc, s.discord_user_id.parse::<u64>().unwrap()));
    stats.duplicate_packets = stats.packet_records
        - stats.ssrcs.iter().map(|s| s.packets).sum::<u64>()
        - outcome.unattributed.iter().map(|(_, n)| n).sum::<u64>();
    Ok(outcome)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{Arc, Mutex};

    use opus2::{Application, Encoder};

    use super::*;

    /// In-memory sink shared with the test for exact PCM comparison.
    #[derive(Clone, Default)]
    pub(crate) struct MemorySink(pub(crate) Arc<Mutex<Vec<i16>>>);

    impl PcmSink for MemorySink {
        fn write_silence(&mut self, samples: u64) -> io::Result<()> {
            let mut pcm = self.0.lock().unwrap();
            let length = pcm.len() + samples as usize;
            pcm.resize(length, 0);
            Ok(())
        }

        fn write_pcm(&mut self, samples: &[i16]) -> io::Result<()> {
            self.0.lock().unwrap().extend_from_slice(samples);
            Ok(())
        }

        fn finish(self: Box<Self>) -> io::Result<()> {
            Ok(())
        }
    }

    pub(crate) type SharedTracks = Arc<Mutex<BTreeMap<u64, MemorySink>>>;

    pub(crate) fn memory_sinks() -> (SinkFactory, SharedTracks) {
        let tracks = SharedTracks::default();
        let shared = Arc::clone(&tracks);
        (
            Box::new(move |user| {
                let sink = MemorySink::default();
                shared.lock().unwrap().insert(user, sink.clone());
                Ok(Some(Box::new(sink) as Box<dyn PcmSink>))
            }),
            tracks,
        )
    }

    /// Valid 20 ms Opus payloads with distinct content.
    pub(crate) fn opus_frames(count: usize) -> Vec<Vec<u8>> {
        let mut encoder = Encoder::new(48_000, Channels::Mono, Application::Voip).unwrap();
        (0..count)
            .map(|index| {
                let pcm = (0..960)
                    .map(|sample| {
                        let phase = (sample + index * 960) as f32 * (200.0 + index as f32 * 37.0)
                            / 48_000.0;
                        ((phase * std::f32::consts::TAU).sin() * 8_000.0) as i16
                    })
                    .collect::<Vec<_>>();
                let mut out = vec![0_u8; 1_500];
                let length = encoder.encode(&pcm, &mut out).unwrap();
                out.truncate(length);
                out
            })
            .collect()
    }

    /// A journal packet whose RTP header agrees with its metadata.
    pub(crate) fn packet(
        ssrc: u32,
        sequence: u16,
        timestamp: u32,
        arrival_millis: u64,
        payload: &[u8],
        event_position: Option<u64>,
    ) -> PacketRecord {
        let mut bytes = vec![0x80, 0x78];
        bytes.extend_from_slice(&sequence.to_be_bytes());
        bytes.extend_from_slice(&timestamp.to_be_bytes());
        bytes.extend_from_slice(&ssrc.to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes.extend_from_slice(&[0xaa; 20]);
        PacketRecord {
            arrival_nanos_since_session_start: arrival_millis * 1_000_000,
            ssrc,
            sequence,
            timestamp,
            payload_start: 12,
            payload_end: (12 + payload.len()) as u32,
            event_position,
            packet: bytes,
        }
    }

    fn settings() -> ReconstructionSettings {
        ReconstructionSettings {
            clock: ArrivalClock::UNITY,
            packet_journal_format: journal::FORMAT_VERSION,
        }
    }

    fn mapping(ssrc: u32, user: u64) -> SessionEvent {
        SessionEvent::speaker_mapping(0, ssrc, Some(user.to_string()), 1)
    }

    fn run(
        events: Vec<SessionEvent>,
        packets: Vec<PacketRecord>,
    ) -> (ReconstructionOutcome, SharedTracks) {
        let (sinks, tracks) = memory_sinks();
        let mut engine = Reconstructor::new(settings(), Some(sinks));
        for event in &events {
            engine.observe_event(event).unwrap();
        }
        for packet in packets {
            engine.observe_packet(packet).unwrap();
        }
        (engine.finish().unwrap(), tracks)
    }

    fn pcm(tracks: &SharedTracks, user: u64) -> Vec<i16> {
        tracks.lock().unwrap()[&user].0.lock().unwrap().clone()
    }

    #[test]
    fn contiguous_media_is_one_run_anchored_at_first_arrival() {
        let frames = opus_frames(3);
        let (outcome, tracks) = run(
            vec![mapping(100, 11)],
            (0..3)
                .map(|i| {
                    packet(
                        100,
                        10 + i as u16,
                        960 * i as u32,
                        1_000 + 18 * i as u64,
                        &frames[i],
                        None,
                    )
                })
                .collect(),
        );

        let track = &outcome.tracks[0];
        assert_eq!(track.reconstruction.segments, [[48_000, 48_000 + 2_880]]);
        assert_eq!(track.length_samples, 50_880);
        assert_eq!(pcm(&tracks, 11).len(), 50_880);
        assert!(pcm(&tracks, 11)[..48_000].iter().all(|s| *s == 0));
        assert!(track.written);
    }

    #[test]
    fn reordered_packets_are_released_in_media_order() {
        let frames = opus_frames(4);
        let ordered = |order: [usize; 4]| {
            order
                .iter()
                .map(|&i| {
                    packet(
                        100,
                        i as u16,
                        960 * i as u32,
                        20 * i as u64 + 5,
                        &frames[i],
                        None,
                    )
                })
                .collect::<Vec<_>>()
        };
        let (expected, expected_pcm) = run(vec![mapping(100, 11)], ordered([0, 1, 2, 3]));
        let (reordered, reordered_pcm) = run(vec![mapping(100, 11)], ordered([0, 2, 1, 3]));

        assert_eq!(
            reordered.tracks[0].reconstruction,
            expected.tracks[0].reconstruction
        );
        assert_eq!(reordered.tracks[0].reconstruction.segments.len(), 1);
        assert_eq!(pcm(&reordered_pcm, 11), pcm(&expected_pcm, 11));
    }

    #[test]
    fn sequence_and_timestamp_wrap_remain_contiguous() {
        let frames = opus_frames(3);
        let packets = (0..3)
            .map(|i| {
                packet(
                    100,
                    u16::MAX.wrapping_add(i as u16),
                    (u32::MAX - 959).wrapping_add(960 * i as u32),
                    20 * i as u64,
                    &frames[i],
                    None,
                )
            })
            .collect();
        let (outcome, _) = run(vec![mapping(100, 11)], packets);
        assert_eq!(outcome.tracks[0].reconstruction.segments, [[0, 2_880]]);
    }

    #[test]
    fn exact_duplicates_are_counted_and_conflicts_rejected() {
        let frames = opus_frames(2);
        let (outcome, _) = run(
            vec![mapping(100, 11)],
            vec![
                packet(100, 1, 0, 0, &frames[0], None),
                packet(100, 1, 0, 1, &frames[0], None),
                packet(100, 2, 960, 20, &frames[1], None),
            ],
        );
        assert_eq!(outcome.provenance.duplicate_packets, 1);
        assert_eq!(outcome.tracks[0].reconstruction.packets, 2);
        assert_eq!(outcome.provenance.ssrcs[0].packets, 2);

        let mut engine = Reconstructor::new(settings(), None);
        engine.observe_event(&mapping(100, 11)).unwrap();
        engine
            .observe_packet(packet(100, 1, 0, 0, &frames[0], None))
            .unwrap();
        engine
            .observe_packet(packet(100, 2, 960, 20, &frames[1], None))
            .unwrap();
        let error = engine
            .observe_packet(packet(100, 1, 0, 40, &frames[1], None))
            .unwrap_err();
        assert!(error.to_string().contains("conflicting packets"));
    }

    #[test]
    fn absent_media_becomes_silence_and_a_new_run_at_arrival() {
        let frames = opus_frames(3);
        let (outcome, tracks) = run(
            vec![mapping(100, 11)],
            vec![
                packet(100, 1, 0, 0, &frames[0], None),
                // Sequence 2 never arrives. Sequence 3 waits for it until the
                // stream ends, then starts a new run at its own arrival.
                packet(100, 3, 1_920, 1_500, &frames[2], None),
            ],
        );
        let track = &outcome.tracks[0];
        assert_eq!(track.reconstruction.segments, [[0, 960], [72_000, 72_960]]);
        assert!(pcm(&tracks, 11)[960..72_000].iter().all(|s| *s == 0));
        assert_eq!(track.reconstruction.late_packets, 0);
    }

    #[test]
    fn startup_reordering_projects_the_anchor_in_native_samples() {
        let frames = opus_frames(3);
        let packets = |first_arrival| {
            vec![
                packet(100, 1, 0, first_arrival, &frames[0], None),
                packet(100, 2, 960, 120, &frames[1], None),
                packet(100, 3, 1920, 140, &frames[2], None),
            ]
        };
        let mut reordered = packets(250);
        reordered.swap(0, 1);
        let (expected, expected_pcm) = run(vec![mapping(100, 11)], packets(100));
        let (actual, actual_pcm) = run(vec![mapping(100, 11)], reordered);
        assert_eq!(actual.tracks[0].reconstruction.segments, [[4800, 7680]]);
        assert_eq!(
            actual.tracks[0].reconstruction,
            expected.tracks[0].reconstruction
        );
        assert_eq!(pcm(&actual_pcm, 11), pcm(&expected_pcm, 11));
    }

    #[test]
    fn remapping_same_ssrc_starts_a_fresh_decoder_and_sequence_epoch() {
        for new_owner in [11, 22] {
            let frames = opus_frames(2);
            let (sinks, tracks) = memory_sinks();
            let mut engine = Reconstructor::new(settings(), Some(sinks));
            engine.observe_event(&mapping(100, 11)).unwrap();
            engine
                .observe_packet(packet(100, 42, 5000, 0, &frames[0], None))
                .unwrap();
            engine
                .observe_event(&SessionEvent::user_disconnected(20_000_000, "11".into()))
                .unwrap();
            engine.observe_event(&mapping(100, new_owner)).unwrap();
            engine
                .observe_packet(packet(100, 42, 0, 200, &frames[1], None))
                .unwrap();
            let outcome = engine.finish().unwrap();
            assert!(outcome.needs_replay.is_empty());
            let (_, fresh) = run(
                vec![mapping(100, new_owner)],
                vec![packet(100, 42, 0, 200, &frames[1], None)],
            );
            assert_eq!(
                pcm(&tracks, new_owner)[9600..],
                pcm(&fresh, new_owner)[9600..]
            );
        }
    }

    #[test]
    fn complete_and_incremental_merge_buffered_transports_across_owner_transfer() {
        let frames = opus_frames(4);
        let replay = |complete| {
            let (sinks, tracks) = memory_sinks();
            let mut engine = Reconstructor::new(settings(), Some(sinks));
            if complete {
                engine.complete_users = Some(BTreeSet::from([11, 22]));
            }
            engine.observe_event(&mapping(100, 11)).unwrap();
            engine.observe_event(&mapping(200, 11)).unwrap();
            engine
                .observe_packet(packet(200, 9, 0, 100, &frames[0], None))
                .unwrap();
            engine
                .observe_packet(packet(100, 1, 0, 200, &frames[1], None))
                .unwrap();
            // The outgoing owner still has an earlier head buffered on 200.
            engine.observe_event(&mapping(100, 22)).unwrap();
            engine
                .observe_packet(packet(100, 1, 10000, 240, &frames[2], None))
                .unwrap();
            engine
                .observe_packet(packet(200, 11, 1920, 1800, &frames[3], None))
                .unwrap();
            let outcome = engine.finish().unwrap();
            assert!(outcome.needs_replay.is_empty());
            assert_eq!(
                outcome.tracks[0].reconstruction.segments,
                [[4800, 5760], [9600, 10560], [86400, 87360]]
            );
            assert_eq!(outcome.tracks[1].reconstruction.segments, [[11520, 12480]]);
            (pcm(&tracks, 11), pcm(&tracks, 22))
        };
        let incremental = replay(false);
        assert_eq!(incremental, replay(true));
        let (_, independent) = run(
            vec![mapping(100, 22)],
            vec![packet(100, 1, 10000, 240, &frames[2], None)],
        );
        assert_eq!(incremental.1, pcm(&independent, 22));
    }

    #[test]
    fn overlapping_speakers_keep_independent_tracks() {
        let frames = opus_frames(2);
        let (outcome, tracks) = run(
            vec![mapping(100, 11), mapping(200, 22)],
            vec![
                packet(100, 1, 0, 100, &frames[0], None),
                packet(200, 50, 7_000, 110, &frames[1], None),
            ],
        );
        assert_eq!(outcome.tracks.len(), 2);
        assert_eq!(outcome.tracks[0].reconstruction.segments, [[4_800, 5_760]]);
        assert_eq!(outcome.tracks[1].reconstruction.segments, [[5_280, 6_240]]);
        assert_eq!(pcm(&tracks, 22).len(), 6_240);
    }

    #[test]
    fn reconnect_and_delayed_identity_route_to_one_user_track() {
        let frames = opus_frames(3);
        let mut engine = Reconstructor::new(settings(), Some(memory_sinks().0));
        engine.observe_event(&mapping(100, 11)).unwrap();
        engine
            .observe_packet(packet(100, 1, 0, 0, &frames[0], None))
            .unwrap();
        engine
            .observe_event(&SessionEvent::user_disconnected(10_000_000, "11".into()))
            .unwrap();
        // New SSRC audio before its mapping is held, then attributed.
        engine
            .observe_packet(packet(200, 9, 0, 500, &frames[1], None))
            .unwrap();
        engine.observe_event(&mapping(200, 11)).unwrap();
        engine
            .observe_packet(packet(200, 10, 960, 520, &frames[2], None))
            .unwrap();
        let outcome = engine.finish().unwrap();

        assert_eq!(outcome.tracks.len(), 1);
        assert_eq!(outcome.tracks[0].source_ssrcs, [100, 200]);
        assert_eq!(
            outcome.tracks[0].reconstruction.segments,
            [[0, 960], [24_000, 25_920]]
        );
        assert_eq!(outcome.provenance.ssrcs[1].held_for_identity, 1);
        assert!(outcome.unattributed.is_empty());
    }

    #[test]
    fn unmapped_audio_is_reported_not_guessed() {
        let frames = opus_frames(1);
        let (outcome, _) = run(Vec::new(), vec![packet(999, 1, 0, 0, &frames[0], None)]);
        assert!(outcome.tracks.is_empty());
        assert_eq!(outcome.unattributed, [(999, 1)]);
        assert!(outcome.unattributed_description().is_some());
    }

    #[test]
    fn invalid_payload_is_counted_without_concealment() {
        let frames = opus_frames(2);
        let (outcome, tracks) = run(
            vec![mapping(100, 11)],
            vec![
                packet(100, 1, 0, 0, &frames[0], None),
                packet(100, 2, 960, 20, &[], None),
                packet(100, 3, 1_920, 40, &frames[1], None),
            ],
        );
        let track = &outcome.tracks[0].reconstruction;
        assert_eq!(track.invalid_packets, 1);
        assert_eq!(track.segments, [[0, 960], [1_920, 2_880]]);
        assert!(pcm(&tracks, 11)[960..1_920].iter().all(|s| *s == 0));
    }

    #[test]
    fn arrival_clock_scale_is_exact_and_explicit() {
        assert_eq!(ArrivalClock::UNITY.sample_position(1_000_000_000), 48_000);
        let repair = ArrivalClock::parse("10/9").unwrap();
        assert_eq!(repair.sample_position(900_000_000), 48_000);
        assert_eq!(ArrivalClock::parse("12/11").unwrap().numerator(), 12);
        assert!(ArrivalClock::parse("3/1").is_err());
        assert!(ArrivalClock::parse("0/1").is_err());
        assert!(ArrivalClock::parse("x").is_err());
    }

    #[test]
    fn attribution_only_mode_counts_without_decoding() {
        let mut engine = Reconstructor::attribution_only(settings());
        engine.observe_event(&mapping(100, 11)).unwrap();
        engine
            .observe_packet(packet(100, 1, 0, 0, &[1, 2, 3], None))
            .unwrap();
        let outcome = engine.finish().unwrap();
        assert_eq!(outcome.provenance.ssrcs[0].packets, 1);
        assert_eq!(outcome.tracks[0].source_ssrcs, [100]);
        assert!(outcome.tracks[0].reconstruction.segments.is_empty());
    }

    #[test]
    fn mismatched_rtp_header_is_rejected() {
        let frames = opus_frames(1);
        let mut record = packet(100, 1, 0, 0, &frames[0], None);
        record.sequence = 2;
        let mut engine = Reconstructor::new(settings(), None);
        assert!(engine.observe_packet(record).is_err());
    }
}
