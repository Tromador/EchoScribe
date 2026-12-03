import argparse
import importlib.util
import io
import json
import math
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


WORKER_DIRECTORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKER_DIRECTORY))
MODULE_PATH = WORKER_DIRECTORY / "diagnose_ranges.py"
SPEC = importlib.util.spec_from_file_location("diagnose_ranges", MODULE_PATH)
diagnose = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(diagnose)


class FakeClock:
    def __init__(self):
        self.value = 0.0

    def __call__(self):
        self.value += 0.25
        return self.value


class DiagnoseRangesTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.session = self.root / "session-test"
        self.session.mkdir()
        (self.session / "tracks").mkdir()
        (self.session / "transcription").mkdir()
        for user_id in (11, 22):
            (self.session / "tracks" / f"user-{user_id}.flac").write_bytes(
                b"substituted by the range extractor"
            )
        self.items = [
            make_item(1, 11, "Alice", 0, 1_000),
            make_item(2, 22, "Bob", 1_500, 2_000),
        ]
        self.manifest = self.session / "transcription" / "work-items.jsonl"
        write_manifest(self.manifest, self.items)
        write_session(self.session)
        self.config = self.root / "echoscribe.toml"
        self.config.write_text(
            """
version = 2

[transcription]
model = "test-model"
device = "cpu"
decoding_strategy = "malsd_batch"
beam_size = 3
vocabulary_file = "vocabulary.txt"
context_score = 1.0
depth_scaling = 2.0
boosting_tree_alpha = 1.0

[segmentation]
vad_enabled = true
""".lstrip(),
            encoding="utf-8",
        )
        (self.root / "vocabulary.txt").write_text(
            " Emperor Coaltongue \n# comment\nAgent #7\n",
            encoding="utf-8",
        )

    def tearDown(self):
        self.temporary.cleanup()

    def test_repeatable_sequence_selection_preserves_requested_order(self):
        selected = diagnose.select_work_items(self.items, [2, 1, 2])

        self.assertEqual([item["sequence"] for item in selected], [2, 1, 2])

    def test_unknown_sequence_is_rejected(self):
        with self.assertRaisesRegex(
            ValueError, "unknown work-item sequence 3"
        ):
            diagnose.select_work_items(self.items, [1, 3])

    def test_source_path_must_remain_within_session(self):
        escaped = dict(self.items[0], source="../outside.flac")
        (self.root / "outside.flac").write_bytes(b"outside")

        with self.assertRaisesRegex(ValueError, "source escapes"):
            diagnose.resolve_source(self.session, escaped)

    def test_acoustic_metrics_use_twenty_millisecond_frames(self):
        samples = [0.0] * 20 + [1.0] * 20

        result = diagnose.acoustic_measurements(samples, sample_rate=1_000)

        self.assertEqual(result["sample_count"], 40)
        self.assertEqual(result["duration_seconds"], 0.04)
        self.assertEqual(result["peak_amplitude"], 1.0)
        self.assertEqual(result["peak_dbfs"], 0.0)
        self.assertAlmostEqual(result["rms_amplitude"], math.sqrt(0.5))
        self.assertAlmostEqual(result["rms_dbfs"], -3.0102999566)
        frames = result["frame_rms_20ms"]
        self.assertEqual(frames["frame_count"], 2)
        self.assertEqual(frames["mean"], 0.5)
        self.assertEqual(frames["standard_deviation"], 0.5)
        self.assertEqual(frames["maximum"], 1.0)

    def test_zero_amplitude_has_no_finite_dbfs_value(self):
        result = diagnose.acoustic_measurements([0.0] * 20, sample_rate=1_000)

        self.assertIsNone(result["peak_dbfs"])
        self.assertIsNone(result["rms_dbfs"])

    def test_run_compares_same_ranges_with_one_model_and_no_session_writes(self):
        output = self.root / "evidence.jsonl"
        args = argparse.Namespace(
            session=self.session, config=self.config,
            sequence=[2, 1], output=output,
        )
        before = {
            path: path.read_bytes()
            for path in self.session.rglob("*") if path.is_file()
        }
        model = object()
        factory = mock.Mock(return_value=model)
        configure = mock.Mock()
        first_audio = [0.1] * 8000
        second_audio = [0.2] * 16000
        extract = mock.Mock(side_effect=[first_audio, second_audio])
        analyse = mock.Mock(side_effect=[False, True])
        from speech_admission import SpeechAdmission

        admission = SpeechAdmission({"silero": analyse}, 1)
        vad_factory = mock.Mock(return_value=admission)
        decode = mock.Mock(side_effect=["one", "two", "three", "four"])
        with redirect_stdout(io.StringIO()):
            evidence = diagnose.run(
                args, model_factory=factory, configure=configure,
                range_extractor=extract, vad_factory=vad_factory,
                decode=decode, clock=FakeClock(),
            )

        factory.assert_called_once()
        model_args = factory.call_args.args[0]
        self.assertEqual(model_args.hotword, ["Emperor Coaltongue", "Agent #7"])
        vad_factory.assert_called_once_with(model_args)
        self.assertEqual(analyse.call_args_list, [
            mock.call(first_audio), mock.call(second_audio),
        ])
        self.assertEqual(extract.call_args_list, [
            mock.call(self.session / self.items[1]["source"], 1500, 2000),
            mock.call(self.session / self.items[0]["source"], 0, 1000),
        ])
        self.assertEqual(configure.call_args_list, [
            mock.call(model, model_args, []),
            mock.call(model, model_args, model_args.hotword),
        ] * 2)
        self.assertEqual(decode.call_args_list, [
            mock.call(model, first_audio), mock.call(model, first_audio),
            mock.call(model, second_audio), mock.call(model, second_audio),
        ])
        self.assertEqual([r["work_item"]["sequence"] for r in evidence], [2, 1])
        self.assertFalse(evidence[0]["vad_admitted"])
        self.assertTrue(evidence[1]["vad_admitted"])
        self.assertEqual(evidence[0]["vad_votes"], {"silero": False})
        self.assertEqual(evidence[1]["vad_votes"], {"silero": True})
        self.assertEqual(evidence[0]["decodes"]["unboosted"]["text"], "one")
        self.assertEqual(evidence[0]["decodes"]["boosted"]["text"], "two")
        self.assertEqual(evidence[0]["decodes"]["boosted"]["elapsed_seconds"], 0.25)
        self.assertEqual([json.loads(line) for line in output.read_text().splitlines()],
                         evidence)
        self.assertEqual({
            path: path.read_bytes()
            for path in self.session.rglob("*") if path.is_file()
        }, before)

    def test_rejects_output_inside_session_before_loading_model(self):
        args = argparse.Namespace(
            session=self.session, config=self.config, sequence=[1],
            output=self.manifest,
        )
        before = self.manifest.read_bytes()
        factory = mock.Mock()
        with self.assertRaisesRegex(ValueError, "outside the session"):
            diagnose.run(args, model_factory=factory)
        factory.assert_not_called()
        self.assertEqual(self.manifest.read_bytes(), before)

    def test_config_loads_phrase_boost_parameters(self):
        settings = diagnose.load_diagnostic_config(self.config)
        self.assertEqual(settings["decoding_strategy"], "malsd_batch")
        self.assertEqual(settings["beam_size"], 3)
        self.assertEqual(settings["context_score"], 1.0)
        self.assertEqual(settings["depth_scaling"], 2.0)
        self.assertEqual(settings["boosting_tree_alpha"], 1.0)
        self.assertTrue(settings["vad_enabled"])
        self.assertEqual(settings["vad_detectors"], ["silero"])
        self.assertEqual(settings["vad_min_votes"], 1)

    def test_configured_vad_policy(self):
        original = self.config.read_text()
        self.config.write_text(original.replace(
            "vad_enabled = true",
            'vad_enabled = true\nvad_detectors = ["silero", "marblenet", "firered"]\n'
            "vad_min_votes = 2",
        ))
        settings = diagnose.load_diagnostic_config(self.config)
        self.assertEqual(settings["vad_detectors"], ["silero", "marblenet", "firered"])
        self.assertEqual(settings["vad_min_votes"], 2)

        for options in (
            'vad_detectors = ["unknown"]',
            'vad_detectors = ["silero", "silero"]',
            'vad_detectors = []',
            'vad_detectors = "silero"',
            "vad_min_votes = 2",
            "vad_min_votes = true",
        ):
            with self.subTest(options=options):
                self.config.write_text(original.replace(
                    "vad_enabled = true", "vad_enabled = true\n" + options,
                ))
                with self.assertRaises(ValueError):
                    diagnose.load_diagnostic_config(self.config)

    def test_invalid_config_is_rejected(self):
        original = self.config.read_text()
        for before, after in (
            ("version = 2", "version = 1"),
            ('decoding_strategy = "malsd_batch"', 'decoding_strategy = "beam"'),
            ("context_score = 1.0", "context_score = nan"),
            ("depth_scaling = 2.0", "depth_scaling = -1.0"),
            ("boosting_tree_alpha = 1.0", "boosting_tree_alpha = true"),
            ("vad_enabled = true", 'vad_enabled = "true"'),
        ):
            with self.subTest(after=after):
                self.config.write_text(original.replace(before, after))
                with self.assertRaises(ValueError):
                    diagnose.load_diagnostic_config(self.config)

    def test_jsonl_contains_one_object_per_work_item(self):
        output = self.root / "evidence.jsonl"
        evidence = [{"work_item": {"sequence": 4}}, {"work_item": {"sequence": 9}}]
        diagnose.write_jsonl(output, evidence)
        self.assertEqual(
            [json.loads(line) for line in output.read_text().splitlines()], evidence
        )

    def test_manifest_failures_are_clear(self):
        self.manifest.unlink()
        with self.assertRaisesRegex(ValueError, "work manifest is missing"):
            diagnose.load_session_manifest(self.session)

        self.manifest.write_text('{"format":1}\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected schema"):
            diagnose.load_session_manifest(self.session)

    def test_format_two_session_and_work_item_are_supported(self):
        item = make_current_item(
            1,
            11,
            "Tromador",
            "Stefan",
            "Stefan",
            "speaker",
            0,
            1_000,
        )
        write_manifest(self.manifest, [item])
        write_session(self.session, manifest_format=2)

        items = diagnose.load_session_manifest(self.session)

        self.assertEqual(items, [item])

        write_manifest(self.manifest, [self.items[0]])
        with self.assertRaisesRegex(ValueError, "session-declared format"):
            diagnose.load_session_manifest(self.session)

    def test_vocabulary_matches_production_missing_and_empty_behaviour(self):
        missing_hotwords, missing_warning = diagnose.load_vocabulary(
            self.root / "missing.txt"
        )
        empty_path = self.root / "empty.txt"
        empty_path.write_text(" \n# comment only\n", encoding="utf-8")
        empty_hotwords, empty_warning = diagnose.load_vocabulary(empty_path)

        self.assertEqual(missing_hotwords, [])
        self.assertIn("is missing", missing_warning)
        self.assertEqual(empty_hotwords, [])
        self.assertIn("contains no vocabulary phrases", empty_warning)


def make_item(sequence, user_id, speaker, start_ms, end_ms):
    return {
        "format": 1,
        "id": f"session-test:{sequence:06d}",
        "session_id": "session-test",
        "sequence": sequence,
        "discord_user_id": str(user_id),
        "speaker": speaker,
        "role": "player",
        "character": None,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "source": f"tracks/user-{user_id}.flac",
        "source_start_ms": start_ms,
        "source_end_ms": end_ms,
    }


def make_current_item(
    sequence, user_id, discord_name, name, speaker, role, start_ms, end_ms
):
    return {
        "format": 2,
        "id": f"session-test:{sequence:06d}",
        "session_id": "session-test",
        "sequence": sequence,
        "discord_user_id": str(user_id),
        "discord_name": discord_name,
        "name": name,
        "speaker": speaker,
        "role": role,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "source": f"tracks/user-{user_id}.flac",
        "source_start_ms": start_ms,
        "source_end_ms": end_ms,
    }


def write_manifest(path, items):
    path.write_text(
        "".join(json.dumps(item) + "\n" for item in items),
        encoding="utf-8",
    )


def write_session(path, manifest_format=1):
    (path / "session.json").write_text(
        json.dumps(
            {
                "files": {
                    "work_items": {
                        "path": "transcription/work-items.jsonl",
                        "format": manifest_format,
                    }
                }
            }
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    unittest.main()
