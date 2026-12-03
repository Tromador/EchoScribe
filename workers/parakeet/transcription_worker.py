#!/usr/bin/env python3
"""Sequential Parakeet worker for one EchoScribe session."""

import argparse
import json
import math
import os
import sys
from pathlib import Path

from speech_admission import DETECTORS, build_admission, validate_policy


LEGACY_WORK_ITEM_FORMAT = 1
WORK_ITEM_FORMAT = 2
SOURCE_SAMPLE_RATE = 48_000
MAX_END_ROUNDING_FRAMES = 47
ASR_SAMPLE_RATE = 16_000

VAD_ACCEPTED = "vad_accepted"
NON_SPEECH_REJECTED = "non_speech_rejected"
LEGACY_WORK_ITEM_FIELDS = {
    "format",
    "id",
    "session_id",
    "sequence",
    "discord_user_id",
    "speaker",
    "role",
    "character",
    "start_ms",
    "end_ms",
    "source",
    "source_start_ms",
    "source_end_ms",
}
WORK_ITEM_FIELDS = {
    "format",
    "id",
    "session_id",
    "sequence",
    "discord_user_id",
    "discord_name",
    "name",
    "speaker",
    "role",
    "start_ms",
    "end_ms",
    "source",
    "source_start_ms",
    "source_end_ms",
}


def parse_bool(value):
    if value == "true":
        return True
    if value == "false":
        return False
    raise argparse.ArgumentTypeError("expected 'true' or 'false'")


def parse_nonnegative_float(value):
    try:
        number = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("expected a number") from error
    if not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("expected a finite non-negative number")
    return number


def parse_positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Transcribe one EchoScribe work manifest in chronological order."
        )
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--session", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--transcript", type=Path, required=True)
    parser.add_argument("--start-sequence", type=int, required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument(
        "--decoding-strategy", choices=("malsd_batch", "greedy_batch"),
        required=True,
    )
    parser.add_argument("--beam-size", type=parse_positive_int, required=True)
    parser.add_argument("--vad-enabled", type=parse_bool, required=True)
    parser.add_argument("--vad-detector", dest="vad_detectors", action="append", choices=DETECTORS)
    parser.add_argument("--vad-min-votes", type=parse_positive_int, default=1)
    parser.add_argument("--context-score", type=parse_nonnegative_float, required=True)
    parser.add_argument("--depth-scaling", type=parse_nonnegative_float, required=True)
    parser.add_argument("--boosting-tree-alpha", type=parse_nonnegative_float, required=True)
    parser.add_argument("--hotword", action="append", default=[])
    args = parser.parse_args(argv)
    if args.vad_detectors is None:
        args.vad_detectors = ["silero"]
    try:
        validate_policy(args.vad_detectors, args.vad_min_votes)
    except ValueError as error:
        parser.error(str(error))
    return args


def load_manifest(path):
    items = []
    with path.open("rb") as manifest:
        for line_number, line in enumerate(manifest, start=1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise ValueError(
                    "malformed work manifest record at line "
                    f"{line_number}: {error}"
                ) from error
            validate_work_item(item, len(items) + 1)
            items.append(item)
    return items


def validate_work_item(item, expected_sequence):
    if not isinstance(item, dict):
        raise ValueError(
            f"work item sequence {expected_sequence} has an unexpected schema"
        )
    item_format = item.get("format")
    expected_fields = (
        LEGACY_WORK_ITEM_FIELDS
        if item_format == LEGACY_WORK_ITEM_FORMAT
        else WORK_ITEM_FIELDS
    )
    if set(item) != expected_fields:
        raise ValueError(
            f"work item sequence {expected_sequence} has an unexpected schema"
        )
    if item_format == LEGACY_WORK_ITEM_FORMAT:
        metadata_valid = (
            item["role"] in ("player", "gm")
            and (
                item["character"] is None
                or isinstance(item["character"], str)
            )
        )
    else:
        metadata_valid = (
            item_format == WORK_ITEM_FORMAT
            and isinstance(item["discord_name"], str)
            and bool(item["discord_name"].strip())
            and "\n" not in item["discord_name"]
            and "\r" not in item["discord_name"]
            and (
                item["name"] is None
                or (
                    isinstance(item["name"], str)
                    and bool(item["name"].strip())
                    and "\n" not in item["name"]
                    and "\r" not in item["name"]
                )
            )
            and isinstance(item["role"], str)
            and bool(item["role"].strip())
            and "\n" not in item["role"]
            and "\r" not in item["role"]
            and (
                item["speaker"] == item["discord_name"]
                or item["speaker"] == item["name"]
            )
        )
    if (
        not metadata_valid
        or item["sequence"] != expected_sequence
        or not isinstance(item["id"], str)
        or not item["id"]
        or not isinstance(item["session_id"], str)
        or not item["session_id"]
        or not isinstance(item["discord_user_id"], str)
        or not item["discord_user_id"].isdigit()
        or not isinstance(item["speaker"], str)
        or not item["speaker"].strip()
        or not isinstance(item["start_ms"], int)
        or not isinstance(item["end_ms"], int)
        or item["start_ms"] >= item["end_ms"]
        or not isinstance(item["source_start_ms"], int)
        or not isinstance(item["source_end_ms"], int)
        or item["source_start_ms"] >= item["source_end_ms"]
        or not isinstance(item["source"], str)
        or not item["source"]
    ):
        raise ValueError(f"invalid work item sequence {expected_sequence}")


def configure_decoding(model, args, vocabulary):
    """Use NeMo's native phrase tree with the selected transducer decoder."""
    from nemo.collections.asr.parts.submodules.rnnt_decoding import (
        RNNTBPEDecodingConfig,
    )
    from omegaconf import OmegaConf

    decoding = OmegaConf.merge(
        OmegaConf.create(
            OmegaConf.to_container(OmegaConf.structured(RNNTBPEDecodingConfig))
        ),
        model.cfg.decoding,
    )
    decoding.strategy = args.decoding_strategy
    decoding.beam.beam_size = args.beam_size
    decoding.beam.return_best_hypothesis = True
    # Explicitly clear any checkpoint-supplied phrase tree before installing
    # the invocation's vocabulary. An empty vocabulary disables boosting.
    for options in (decoding.beam, decoding.greedy):
        options.boosting_tree.model_path = None
        options.boosting_tree.key_phrases_file = None
        options.boosting_tree.key_phrases_list = None
        options.boosting_tree.key_phrase_items_list = None
        options.boosting_tree_alpha = 0.0

    options = (
        decoding.beam if args.decoding_strategy == "malsd_batch"
        else decoding.greedy
    )
    if vocabulary and args.boosting_tree_alpha != 0:
        options.boosting_tree.key_phrases_list = list(vocabulary)
        options.boosting_tree.context_score = args.context_score
        options.boosting_tree.depth_scaling = args.depth_scaling
        options.boosting_tree_alpha = args.boosting_tree_alpha
    model.change_decoding_strategy(decoding, verbose=False)


def default_model_factory(args):
    from huggingface_hub import hf_hub_download
    from nemo.collections.asr.models import ASRModel

    # The configured model is a Hugging Face NeMo checkpoint repository.
    checkpoint = hf_hub_download(
        repo_id=args.model,
        filename=f"{args.model.rsplit('/', 1)[-1]}.nemo",
    )
    model = ASRModel.restore_from(checkpoint, map_location="cpu")
    model = model.float().to(args.device).eval()
    configure_decoding(model, args, args.hotword)
    return model


def default_vad_factory(args):
    return build_admission(args.vad_detectors, args.vad_min_votes, args.device)


def extract_audio_range(source_path, start_ms, end_ms):
    """Read only the bounded source range, then resample once in memory."""
    import soundfile
    import torch
    import torchaudio

    with soundfile.SoundFile(source_path) as source:
        sample_rate = source.samplerate
        if sample_rate != SOURCE_SAMPLE_RATE or source.channels != 1:
            raise ValueError(
                f"routine source {source_path} is not mono 48 kHz audio"
            )
        start_frame = start_ms * sample_rate // 1_000
        requested_end_frame = (end_ms * sample_rate + 999) // 1_000
        end_overrun = max(0, requested_end_frame - len(source))
        if end_overrun > MAX_END_ROUNDING_FRAMES:
            raise ValueError(
                f"source {source_path} is {end_overrun} frames "
                "shorter than "
                f"the requested range ending at {end_ms} ms"
            )
        # Work-item milliseconds may round the physical final sample
        # upwards by 47 frames, but a larger shortfall is damaged input.
        end_frame = min(requested_end_frame, len(source))
        if start_frame < 0 or start_frame >= end_frame:
            raise ValueError(
                f"source range {start_ms}..{end_ms} ms is outside "
                f"{source_path}"
            )
        source.seek(start_frame)
        audio = source.read(end_frame - start_frame, dtype="float32")
        if len(audio) != end_frame - start_frame:
            raise ValueError(f"short read from source {source_path}")

    return torchaudio.functional.resample(
        torch.from_numpy(audio), SOURCE_SAMPLE_RATE, ASR_SAMPLE_RATE
    ).numpy()


def decode_range(model, audio):
    hypotheses = model.transcribe(
        audio=[audio], batch_size=1, return_hypotheses=True, verbose=False,
    )
    if len(hypotheses) != 1 or not isinstance(hypotheses[0].text, str):
        raise ValueError("expected exactly one text hypothesis per work item")
    # One work item must remain one physical transcript line.
    return " ".join(hypotheses[0].text.split())


def committed_result_count(path):
    data = path.read_bytes()
    if data and not data.endswith(b"\n"):
        raise ValueError(
            "results authority has an unreconciled truncated record"
        )
    return sum(1 for line in data.splitlines() if line.strip())


def result_from_item(item, text):
    result = {
        "format": item["format"],
        "work_item_id": item["id"],
        "session_id": item["session_id"],
        "sequence": item["sequence"],
        "discord_user_id": item["discord_user_id"],
        "speaker": item["speaker"],
        "role": item["role"],
        "start_ms": item["start_ms"],
        "end_ms": item["end_ms"],
        "source": item["source"],
        "source_start_ms": item["source_start_ms"],
        "source_end_ms": item["source_end_ms"],
        "text": text,
        "status": "complete",
    }
    if item["format"] == LEGACY_WORK_ITEM_FORMAT:
        result["character"] = item["character"]
    else:
        result["discord_name"] = item["discord_name"]
        result["name"] = item["name"]
    return result


def transcript_line(result):
    if not result["text"].strip():
        return ""
    elapsed_seconds = result["start_ms"] // 1_000
    hours = elapsed_seconds // 3_600
    minutes = elapsed_seconds % 3_600 // 60
    seconds = elapsed_seconds % 60
    return (
        f"[{hours:02d}:{minutes:02d}:{seconds:02d}] "
        f"{result['speaker']}: {result['text']}\n"
    )


def append_and_sync(path, data):
    with path.open("ab") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())


def process(
    args,
    model_factory=default_model_factory,
    range_extractor=extract_audio_range,
    vad_factory=default_vad_factory,
):
    items = load_manifest(args.manifest)
    if args.start_sequence < 1 or args.start_sequence > len(items) + 1:
        raise ValueError("start sequence is outside the work manifest")
    if committed_result_count(args.results) != args.start_sequence - 1:
        raise ValueError(
            "results prefix does not match the requested start sequence"
        )
    if args.start_sequence == len(items) + 1:
        return

    session_directory = args.session.resolve()
    model = model_factory(args)
    vad_analyser = vad_factory(args) if args.vad_enabled else None
    vad_counts = {VAD_ACCEPTED: 0, NON_SPEECH_REJECTED: 0}
    decoded = 0
    empty = 0

    for item in items[args.start_sequence - 1:]:
        source_path = (session_directory / item["source"]).resolve()
        try:
            source_path.relative_to(session_directory)
        except ValueError as error:
            raise ValueError(
                f"work item {item['id']} source escapes the session directory"
            ) from error

        audio = range_extractor(
            source_path, item["source_start_ms"], item["source_end_ms"]
        )
        if vad_analyser is not None:
            decision = (
                VAD_ACCEPTED if vad_analyser(audio) else NON_SPEECH_REJECTED
            )
            vad_counts[decision] += 1
        else:
            decision = None

        if decision == NON_SPEECH_REJECTED:
            text = ""
        else:
            text = decode_range(model, audio)
            decoded += 1
            empty += not bool(text)

        result = result_from_item(item, text)
        encoded = (
            json.dumps(
                result, ensure_ascii=False, separators=(",", ":")
            )
            + "\n"
        ).encode("utf-8")
        append_and_sync(args.results, encoded)
        line = transcript_line(result)
        if line:
            append_and_sync(args.transcript, line.encode("utf-8"))

    if args.vad_enabled:
        print(
            f"VAD accepted: {vad_counts[VAD_ACCEPTED]}; "
            f"non-speech rejected: {vad_counts[NON_SPEECH_REJECTED]}"
        )
    print(f"Decoded: {decoded}; empty decodes: {empty}")


def main(argv=None):
    args = parse_args(argv)
    try:
        process(args)
    except Exception as error:
        # Worker diagnostics belong on the process boundary.
        print(
            f"EchoScribe transcription worker failed: {error}",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
