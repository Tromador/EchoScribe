//! Binary packet-journal format.
//!
//! All integers use little-endian byte order. The file begins with a fixed
//! header, followed by records consisting of a four-byte body length and the
//! body itself. An incomplete final length or body is treated as a recoverable
//! truncated tail.
//!
//! Format 2 is the routine recording authority. It appends the number of
//! event-journal records which preceded the packet in capture-consumer order,
//! so packet attribution can be replayed exactly. Format 1 remains readable for
//! the historical corpus, whose packets can only be ordered against identity
//! evidence by timestamp.

use std::io::{self, ErrorKind, Read, Write};

const MAGIC: &[u8; 8] = b"ECHOPKT\0";
pub(crate) const LEGACY_FORMAT_VERSION: u16 = 1;
pub(crate) const FORMAT_VERSION: u16 = 2;
const FILE_HEADER_LENGTH: u16 = 12;
const RECORD_METADATA_LENGTH_V1: usize = 30;
const RECORD_METADATA_LENGTH_V2: usize = 38;
const MAX_PACKET_LENGTH: usize = 65_536;

#[derive(Debug, Clone, Eq, PartialEq)]
/// One decrypted RTP packet plus arrival and embedded-payload metadata.
pub(crate) struct PacketRecord {
    pub(crate) arrival_nanos_since_session_start: u64,
    pub(crate) ssrc: u32,
    pub(crate) sequence: u16,
    pub(crate) timestamp: u32,
    pub(crate) payload_start: u32,
    pub(crate) payload_end: u32,
    /// Event-journal records written before this packet. Absent in format 1.
    pub(crate) event_position: Option<u64>,
    pub(crate) packet: Vec<u8>,
}

impl PacketRecord {
    /// The Opus frame within the retained transport packet.
    pub(crate) fn opus_payload(&self) -> Option<&[u8]> {
        self.packet
            .get(self.payload_start as usize..self.payload_end as usize)
    }
}

#[derive(Debug, Eq, PartialEq)]
/// A truncated final record is distinguished from corruption in complete data.
pub(crate) enum ReadRecord {
    Record(PacketRecord),
    EndOfFile,
    TruncatedTail,
}

pub(crate) fn write_file_header(writer: &mut impl Write) -> io::Result<()> {
    write_versioned_file_header(writer, FORMAT_VERSION)
}

#[cfg(test)]
pub(crate) fn write_legacy_file_header(writer: &mut impl Write) -> io::Result<()> {
    write_versioned_file_header(writer, LEGACY_FORMAT_VERSION)
}

fn write_versioned_file_header(writer: &mut impl Write, version: u16) -> io::Result<()> {
    writer.write_all(MAGIC)?;
    writer.write_all(&version.to_le_bytes())?;
    writer.write_all(&FILE_HEADER_LENGTH.to_le_bytes())
}

/// Validate the header and return the journal format version.
pub(crate) fn read_file_header(reader: &mut impl Read) -> io::Result<u16> {
    let mut header = [0_u8; FILE_HEADER_LENGTH as usize];

    if read_up_to(reader, &mut header)? != header.len() {
        return Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "packet journal has an incomplete file header",
        ));
    }

    if &header[..MAGIC.len()] != MAGIC {
        return Err(invalid_data("packet journal has an invalid magic value"));
    }

    let version = u16::from_le_bytes([header[8], header[9]]);
    if !matches!(version, LEGACY_FORMAT_VERSION | FORMAT_VERSION) {
        return Err(invalid_data(format!(
            "unsupported packet journal version {version}"
        )));
    }

    let header_length = u16::from_le_bytes([header[10], header[11]]);
    if header_length != FILE_HEADER_LENGTH {
        return Err(invalid_data(format!(
            "unsupported packet journal header length {header_length}"
        )));
    }

    Ok(version)
}

/// Write one current-format record; the event position is mandatory.
pub(crate) fn write_record(writer: &mut impl Write, record: &PacketRecord) -> io::Result<()> {
    let event_position = record
        .event_position
        .ok_or_else(|| invalid_input("packet journal format 2 requires an event position"))?;
    write_record_body(writer, record, Some(event_position))
}

#[cfg(test)]
pub(crate) fn write_legacy_record(
    writer: &mut impl Write,
    record: &PacketRecord,
) -> io::Result<()> {
    write_record_body(writer, record, None)
}

fn write_record_body(
    writer: &mut impl Write,
    record: &PacketRecord,
    event_position: Option<u64>,
) -> io::Result<()> {
    // Bounds refer to the complete retained packet, preserving original
    // transport evidence rather than journalling only a copied Opus slice.
    validate_payload_bounds(record)?;

    if record.packet.len() > MAX_PACKET_LENGTH {
        return Err(invalid_input("packet journal record is too large"));
    }
    let packet_length = record.packet.len() as u32;
    let metadata_length = if event_position.is_some() {
        RECORD_METADATA_LENGTH_V2
    } else {
        RECORD_METADATA_LENGTH_V1
    };
    let body_length = (metadata_length + record.packet.len()) as u32;

    writer.write_all(&body_length.to_le_bytes())?;
    writer.write_all(&record.arrival_nanos_since_session_start.to_le_bytes())?;
    writer.write_all(&record.ssrc.to_le_bytes())?;
    writer.write_all(&record.sequence.to_le_bytes())?;
    writer.write_all(&record.timestamp.to_le_bytes())?;
    writer.write_all(&record.payload_start.to_le_bytes())?;
    writer.write_all(&record.payload_end.to_le_bytes())?;
    if let Some(event_position) = event_position {
        writer.write_all(&event_position.to_le_bytes())?;
    }
    writer.write_all(&packet_length.to_le_bytes())?;
    writer.write_all(&record.packet)
}

/// Encoded size of one record, including its length prefix.
pub(crate) fn encoded_record_length(format: u16, record: &PacketRecord) -> u64 {
    let metadata = if format == LEGACY_FORMAT_VERSION {
        RECORD_METADATA_LENGTH_V1
    } else {
        RECORD_METADATA_LENGTH_V2
    };
    (4 + metadata + record.packet.len()) as u64
}

pub(crate) fn read_record(reader: &mut impl Read, format: u16) -> io::Result<ReadRecord> {
    let metadata_length = match format {
        LEGACY_FORMAT_VERSION => RECORD_METADATA_LENGTH_V1,
        FORMAT_VERSION => RECORD_METADATA_LENGTH_V2,
        _ => {
            return Err(invalid_data(format!(
                "unsupported packet journal version {format}"
            )));
        }
    };
    let mut length_bytes = [0_u8; 4];

    // EOF before a new length is clean; EOF after any part of a record is a
    // recoverable crash tail.
    match read_up_to(reader, &mut length_bytes)? {
        0 => return Ok(ReadRecord::EndOfFile),
        4 => {}
        _ => return Ok(ReadRecord::TruncatedTail),
    }

    let body_length = u32::from_le_bytes(length_bytes) as usize;
    if !(metadata_length..=metadata_length + MAX_PACKET_LENGTH).contains(&body_length) {
        return Err(invalid_data(format!(
            "invalid packet journal record length {body_length}"
        )));
    }

    let mut body = vec![0_u8; body_length];
    if read_up_to(reader, &mut body)? != body_length {
        return Ok(ReadRecord::TruncatedTail);
    }

    let u32_at = |offset: usize| {
        u32::from_le_bytes(
            body[offset..offset + 4]
                .try_into()
                .expect("fixed metadata slice"),
        )
    };
    let (event_position, packet_length_offset) = if format == FORMAT_VERSION {
        (
            Some(u64::from_le_bytes(
                body[26..34].try_into().expect("fixed metadata slice"),
            )),
            34,
        )
    } else {
        (None, 26)
    };
    let packet_length = u32_at(packet_length_offset) as usize;
    if metadata_length + packet_length != body_length {
        return Err(invalid_data(format!(
            "record body length {body_length} does not match packet length {packet_length}"
        )));
    }

    let record = PacketRecord {
        arrival_nanos_since_session_start: u64::from_le_bytes(
            body[0..8].try_into().expect("fixed metadata slice"),
        ),
        ssrc: u32_at(8),
        sequence: u16::from_le_bytes(body[12..14].try_into().expect("fixed metadata slice")),
        timestamp: u32_at(14),
        payload_start: u32_at(18),
        payload_end: u32_at(22),
        event_position,
        packet: body[metadata_length..].to_vec(),
    };

    validate_payload_bounds(&record).map_err(|error| invalid_data(error.to_string()))?;

    Ok(ReadRecord::Record(record))
}

fn validate_payload_bounds(record: &PacketRecord) -> io::Result<()> {
    let packet_length = u32::try_from(record.packet.len())
        .map_err(|_| invalid_input("RTP packet is too large to journal"))?;

    if record.payload_start > record.payload_end || record.payload_end > packet_length {
        return Err(invalid_input(format!(
            "invalid payload bounds {}..{} for a {}-byte packet",
            record.payload_start, record.payload_end, packet_length
        )));
    }

    Ok(())
}

fn read_up_to(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;

    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }

    Ok(filled)
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message.into())
}

fn invalid_input(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message.into())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    fn packet_record(sequence: u16) -> PacketRecord {
        PacketRecord {
            arrival_nanos_since_session_start: u64::from(sequence) * 20_000_000,
            ssrc: 4326,
            sequence,
            timestamp: u32::from(sequence) * 960,
            payload_start: 12,
            payload_end: 16,
            event_position: Some(u64::from(sequence) / 2),
            packet: vec![
                0x80, 0x78, 0, 0, 0, 0, 0, 0, 0, 0, 0x10, 0xE6, 0x01, 2, 3, 4,
            ],
        }
    }

    #[test]
    fn file_and_records_round_trip() {
        let first = packet_record(10);
        let second = packet_record(11);
        let mut bytes = Vec::new();

        write_file_header(&mut bytes).unwrap();
        write_record(&mut bytes, &first).unwrap();
        write_record(&mut bytes, &second).unwrap();

        let mut reader = Cursor::new(bytes);
        let format = read_file_header(&mut reader).unwrap();
        assert_eq!(format, FORMAT_VERSION);
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::Record(first.clone())
        );
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::Record(second)
        );
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::EndOfFile
        );
        assert_eq!(
            encoded_record_length(FORMAT_VERSION, &first),
            4 + 38 + first.packet.len() as u64
        );
    }

    #[test]
    fn historical_format_one_records_remain_readable() {
        let mut first = packet_record(10);
        first.event_position = None;
        let mut bytes = Vec::new();
        write_legacy_file_header(&mut bytes).unwrap();
        write_legacy_record(&mut bytes, &first).unwrap();

        let mut reader = Cursor::new(bytes);
        let format = read_file_header(&mut reader).unwrap();
        assert_eq!(format, LEGACY_FORMAT_VERSION);
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::Record(first)
        );
    }

    #[test]
    fn current_format_requires_an_event_position() {
        let mut record = packet_record(10);
        record.event_position = None;

        let error = write_record(&mut Vec::new(), &record).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn incomplete_final_record_is_a_recoverable_tail() {
        let first = packet_record(10);
        let second = packet_record(11);
        let mut bytes = Vec::new();

        write_file_header(&mut bytes).unwrap();
        write_record(&mut bytes, &first).unwrap();
        write_record(&mut bytes, &second).unwrap();
        bytes.truncate(bytes.len() - 3);

        let mut reader = Cursor::new(bytes);
        let format = read_file_header(&mut reader).unwrap();
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::Record(first)
        );
        assert_eq!(
            read_record(&mut reader, format).unwrap(),
            ReadRecord::TruncatedTail
        );
    }

    #[test]
    fn invalid_payload_bounds_are_rejected() {
        let mut record = packet_record(10);
        record.payload_end = record.packet.len() as u32 + 1;

        let error = write_record(&mut Vec::new(), &record).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(error.to_string().contains("invalid payload bounds"));
    }
}
