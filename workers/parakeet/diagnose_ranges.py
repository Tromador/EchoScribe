#!/usr/bin/env python3
"""Replay selected EchoScribe work items for transcription diagnosis."""

import argparse
import json
import math
import sys
import time
import tomllib
from pathlib import Path
from types import SimpleNamespace

import transcription_worker as production_worker


SESSION_FILE_NAME = "session.json"
SUPPORTED_CONFIG_VERSION = 2
SUPPORTED_WORK_MANIFEST_FORMATS = {
    production_worker.LEGACY_WORK_ITEM_FORMAT,
    production_worker.WORK_ITEM_FORMAT,
}
ASR_SAMPLE_RATE = production_worker.ASR_SAMPLE_RATE
FRAME_RMS_MILLISECONDS = 20

UNBOOSTED = "unboosted"
BOOSTED = "boosted"


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Replay selected EchoScribe work-item ranges through diagnostic "
            "Parakeet configurations."
        )
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--sequence", type=int, action="append", required=True)
    parser.add_argument("--output", type=Path)
    return parser.parse_args(argv)


def load_diagnostic_config(path):
    """Load production transcription settings without Discord validation."""
    try:
        config = tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as error:
        raise ValueError(f"configuration file is missing: {path}") from error
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as error:
        raise ValueError(
            f"failed to read configuration file {path}: {error}"
        ) from error

    if (
        not isinstance(config, dict)
        or config.get("version") != SUPPORTED_CONFIG_VERSION
    ):
        raise ValueError(
            "unsupported or missing configuration version; expected 2"
        )
    transcription = config.get("transcription")
    if not isinstance(transcription, dict):
        raise ValueError("configuration is missing [transcription]")

    settings = {}
    for field in ("model", "device", "decoding_strategy"):
        value = transcription.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"transcription.{field} must not be empty")
        settings[field] = value

    beam_size = transcription.get("beam_size")
    if (
        not isinstance(beam_size, int)
        or isinstance(beam_size, bool)
        or beam_size <= 0
    ):
        raise ValueError("transcription.beam_size must be greater than zero")
    settings["beam_size"] = beam_size
    if settings["decoding_strategy"] not in ("malsd_batch", "greedy_batch"):
        raise ValueError("invalid transcription.decoding_strategy")
    for field in ("context_score", "depth_scaling", "boosting_tree_alpha"):
        value = transcription.get(field)
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value < 0
        ):
            raise ValueError(f"transcription.{field} must be finite and non-negative")
        settings[field] = float(value)
    segmentation = config.get("segmentation")
    if not isinstance(segmentation, dict) or not isinstance(
        segmentation.get("vad_enabled"), bool
    ):
        raise ValueError("segmentation.vad_enabled must be a Boolean")
    settings["vad_enabled"] = segmentation["vad_enabled"]
    detectors = segmentation.get("vad_detectors", ["silero"])
    min_votes = segmentation.get("vad_min_votes", 1)
    if not isinstance(detectors, list):
        raise ValueError("segmentation.vad_detectors must be a list")
    production_worker.validate_policy(detectors, min_votes)
    settings["vad_detectors"] = detectors
    settings["vad_min_votes"] = min_votes

    vocabulary_value = transcription.get("vocabulary_file")
    if not isinstance(vocabulary_value, str) or not vocabulary_value:
        raise ValueError("transcription.vocabulary_file must not be empty")
    vocabulary_path = Path(vocabulary_value)
    if not vocabulary_path.is_absolute():
        vocabulary_path = path.parent / vocabulary_path
    hotwords, warning = load_vocabulary(vocabulary_path)
    settings["hotword"] = hotwords
    settings["vocabulary_warning"] = warning
    return settings


def load_vocabulary(path):
    """Faithfully reproduce production vocabulary parsing and warnings."""
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return (
            [],
            f"vocabulary file {path} is missing; continuing without hotwords",
        )
    except OSError as error:
        raise ValueError(
            f"failed to read vocabulary file {path}: {error}"
        ) from error

    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ValueError(
            f"vocabulary file {path} is not valid UTF-8"
        ) from error
    hotwords = [
        line
        for line in (line.strip() for line in text.splitlines())
        if line and not line.startswith("#")
    ]
    warning = None
    if not hotwords:
        warning = (
            f"vocabulary file {path} contains no vocabulary phrases; "
            "continuing without hotwords"
        )
    return hotwords, warning


def load_session_manifest(session_directory):
    if not session_directory.is_dir():
        raise ValueError(f"session directory is missing: {session_directory}")

    session_path = session_directory / SESSION_FILE_NAME
    try:
        session = json.loads(session_path.read_bytes())
    except FileNotFoundError as error:
        raise ValueError(
            f"session metadata is missing: {session_path}"
        ) from error
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(
            f"malformed session metadata {session_path}: {error}"
        ) from error

    try:
        description = session["files"]["work_items"]
        manifest_value = description["path"]
        manifest_format = description["format"]
    except (KeyError, TypeError) as error:
        raise ValueError(
            "session does not declare an existing work manifest"
        ) from error
    if (
        not isinstance(manifest_value, str)
        or not manifest_value
        or manifest_format not in SUPPORTED_WORK_MANIFEST_FORMATS
    ):
        raise ValueError("session work-manifest description is malformed")

    manifest_path = resolve_within_session(
        session_directory,
        manifest_value,
        "work manifest",
    )
    try:
        items = production_worker.load_manifest(manifest_path)
    except FileNotFoundError as error:
        raise ValueError(
            f"work manifest is missing: {manifest_path}"
        ) from error
    except OSError as error:
        raise ValueError(
            f"failed to read work manifest {manifest_path}: {error}"
        ) from error
    if any(item["format"] != manifest_format for item in items):
        raise ValueError(
            "work manifest records do not match the session-declared format"
        )
    return items


def select_work_items(items, sequences):
    by_sequence = {item["sequence"]: item for item in items}
    selected = []
    for sequence in sequences:
        item = by_sequence.get(sequence)
        if item is None:
            raise ValueError(f"unknown work-item sequence {sequence}")
        selected.append(item)
    return selected


def resolve_within_session(session_directory, path_value, label):
    session_directory = session_directory.resolve()
    resolved = (session_directory / path_value).resolve()
    try:
        resolved.relative_to(session_directory)
    except ValueError as error:
        raise ValueError(f"{label} escapes the session directory") from error
    return resolved


def resolve_source(session_directory, item):
    source_path = resolve_within_session(
        session_directory,
        item["source"],
        f"work item {item['id']} source",
    )
    if not source_path.is_file():
        raise ValueError(
            f"work item {item['id']} source is missing: {source_path}"
        )
    return source_path


def amplitude_dbfs(amplitude):
    if amplitude <= 0.0:
        return None
    return 20.0 * math.log10(amplitude)


def root_mean_square(samples):
    if len(samples) == 0:
        return 0.0
    return math.sqrt(
        sum(float(sample) * float(sample) for sample in samples) / len(samples)
    )


def acoustic_measurements(samples, sample_rate):
    if sample_rate <= 0:
        raise ValueError("audio sample rate must be greater than zero")
    sample_count = len(samples)
    peak = max((abs(float(sample)) for sample in samples), default=0.0)
    rms = root_mean_square(samples)

    frame_size = sample_rate * FRAME_RMS_MILLISECONDS // 1_000
    frame_values = [
        root_mean_square(samples[offset:offset + frame_size])
        for offset in range(0, sample_count, frame_size)
    ]
    if frame_values:
        frame_mean = sum(frame_values) / len(frame_values)
        frame_variance = sum(
            (value - frame_mean) ** 2 for value in frame_values
        ) / len(frame_values)
        frame_standard_deviation = math.sqrt(frame_variance)
        frame_maximum = max(frame_values)
    else:
        frame_mean = 0.0
        frame_standard_deviation = 0.0
        frame_maximum = 0.0

    return {
        "sample_rate_hz": sample_rate,
        "sample_count": sample_count,
        "duration_seconds": sample_count / sample_rate,
        "peak_amplitude": peak,
        "peak_dbfs": amplitude_dbfs(peak),
        "rms_amplitude": rms,
        "rms_dbfs": amplitude_dbfs(rms),
        "frame_rms_20ms": {
            "frame_count": len(frame_values),
            "mean": frame_mean,
            "standard_deviation": frame_standard_deviation,
            "maximum": frame_maximum,
        },
    }


def work_item_metadata(item):
    metadata = {
        "sequence": item["sequence"],
        "work_item_id": item["id"],
        "session_id": item["session_id"],
        "discord_user_id": item["discord_user_id"],
        "speaker": item["speaker"],
        "role": item["role"],
        "discord_name": item.get("discord_name", item["speaker"]),
        "name": item.get("name"),
        "character": item.get("character"),
        "work_item_start_ms": item["start_ms"],
        "work_item_end_ms": item["end_ms"],
        "work_item_duration_ms": item["end_ms"] - item["start_ms"],
        "source_path": item["source"],
        "source_start_ms": item["source_start_ms"],
        "source_end_ms": item["source_end_ms"],
        "source_duration_ms": (
            item["source_end_ms"] - item["source_start_ms"]
        ),
    }
    return metadata


def run(
    args,
    model_factory=production_worker.default_model_factory,
    configure=production_worker.configure_decoding,
    range_extractor=production_worker.extract_audio_range,
    vad_factory=production_worker.default_vad_factory,
    decode=production_worker.decode_range,
    clock=time.perf_counter,
):
    session_directory = args.session.resolve()
    selected = select_work_items(
        load_session_manifest(session_directory), args.sequence
    )
    settings = load_diagnostic_config(args.config)
    if settings["vocabulary_warning"]:
        print(settings["vocabulary_warning"], file=sys.stderr)
    # Diagnostic output must never overwrite session authority or audio.
    if args.output is not None and args.output.resolve().is_relative_to(
        session_directory
    ):
        raise ValueError("diagnostic output must be outside the session directory")

    sources = [resolve_source(session_directory, item) for item in selected]
    model_args = SimpleNamespace(**settings)
    model = model_factory(model_args)
    admission = vad_factory(model_args) if model_args.vad_enabled else None
    evidence = []

    for item, source in zip(selected, sources, strict=True):
        audio = range_extractor(
            source, item["source_start_ms"], item["source_end_ms"]
        )
        votes = admission.votes(audio) if admission is not None else None
        admitted = admission.admits(votes) if votes is not None else None
        record = {
            "work_item": work_item_metadata(item),
            "model": {
                field: settings[field]
                for field in (
                    "model", "device", "decoding_strategy", "beam_size",
                    "context_score", "depth_scaling", "boosting_tree_alpha",
                )
            },
            "vocabulary": list(model_args.hotword),
            "acoustics": acoustic_measurements(audio, ASR_SAMPLE_RATE),
            "vad_enabled": model_args.vad_enabled,
            "vad_detectors": model_args.vad_detectors,
            "vad_min_votes": model_args.vad_min_votes,
            "vad_votes": votes,
            "vad_admitted": admitted,
            "decodes": {},
        }
        # Compare the decoder independently of VAD, including rejected ranges.
        for label, vocabulary in (
            (UNBOOSTED, []), (BOOSTED, model_args.hotword),
        ):
            configure(model, model_args, vocabulary)
            started = clock()
            text = decode(model, audio)
            record["decodes"][label] = {
                "text": text,
                "elapsed_seconds": clock() - started,
                "boosting_enabled": bool(
                    vocabulary and model_args.boosting_tree_alpha
                ),
            }
        evidence.append(record)

    for record in evidence:
        print(f"Work item {record['work_item']['sequence']}: "
              f"{record['acoustics']['duration_seconds']:.3f}s; "
              f"VAD admitted: {record['vad_admitted']}")
        print(f"  RMS dBFS: {record['acoustics']['rms_dbfs']}; "
              f"peak dBFS: {record['acoustics']['peak_dbfs']}")
        for label, result in record["decodes"].items():
            print(f"  {label}: {result['text']} "
                  f"({result['elapsed_seconds']:.3f}s)")
    if args.output is not None:
        write_jsonl(args.output, evidence)
    return evidence


def write_jsonl(path, evidence):
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for item_evidence in evidence:
            output.write(
                json.dumps(
                    item_evidence,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            )
            output.write("\n")


def main(argv=None):
    args = parse_args(argv)
    try:
        run(args)
    except Exception as error:
        print(f"EchoScribe diagnostic replay failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
