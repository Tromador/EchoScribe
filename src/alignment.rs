//! Shared positioning of routine user tracks and transcription work ranges.
use std::io;

use crate::diagnostics::SAMPLES_PER_TICK;

pub(crate) struct FrameSpan {
    pub(crate) start: u64,
    pub(crate) end: u64,
    pub(crate) source_start: u64,
    pub(crate) source_end: u64,
    pub(crate) silence: u64,
}

/// Legacy tracks accumulated silence by tick count, independent of frame
/// length. Current tracks use absolute sample positions on the playout clock.
pub(crate) fn frame_span(
    absolute: bool,
    tick: u64,
    next_tick: u64,
    written: u64,
    samples: u64,
) -> io::Result<FrameSpan> {
    let overflow = || io::Error::other("audio alignment sample offset overflow");
    let start = tick.checked_mul(SAMPLES_PER_TICK).ok_or_else(overflow)?;
    let end = start.checked_add(samples).ok_or_else(overflow)?;

    if tick < next_tick || (absolute && start < written) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("audio at tick {tick} overlaps or precedes earlier audio"),
        ));
    }

    let silence = if absolute {
        start - written
    } else {
        (tick - next_tick)
            .checked_mul(SAMPLES_PER_TICK)
            .ok_or_else(overflow)?
    };
    let source_start = written.checked_add(silence).ok_or_else(overflow)?;
    let source_end = source_start.checked_add(samples).ok_or_else(overflow)?;
    Ok(FrameSpan {
        start,
        end,
        source_start,
        source_end,
        silence,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_positions_preserve_short_and_long_frames_without_drift() {
        let first = frame_span(true, 10, 0, 0, 480).unwrap();
        let second = frame_span(true, 11, 11, first.source_end, 1920).unwrap();
        let third = frame_span(true, 14, 12, second.source_end, 960).unwrap();
        assert_eq!(second.silence, 480);
        assert_eq!(third.silence, 960);
        assert_eq!(third.source_start, 14 * SAMPLES_PER_TICK);
        assert_eq!(third.source_end, 15 * SAMPLES_PER_TICK);
    }

    #[test]
    fn absolute_overlap_is_rejected_without_dropping_samples() {
        assert!(frame_span(true, 11, 11, 12 * SAMPLES_PER_TICK, 960).is_err());
    }

    #[test]
    fn legacy_offsets_still_match_existing_displaced_tracks() {
        let first = frame_span(false, 10, 0, 0, 1920).unwrap();
        let second = frame_span(false, 11, 11, first.source_end, 960).unwrap();
        assert_eq!(second.start, 11 * SAMPLES_PER_TICK);
        assert_eq!(second.source_start, 12 * SAMPLES_PER_TICK);
    }
}
