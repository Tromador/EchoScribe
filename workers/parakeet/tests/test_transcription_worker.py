import argparse
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


WORKER_DIRECTORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKER_DIRECTORY))
MODULE_PATH = WORKER_DIRECTORY / "transcription_worker.py"
SPEC = importlib.util.spec_from_file_location(
    "transcription_worker", MODULE_PATH
)
worker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(worker)


class FakeModel:
    def __init__(self, responses, fail_on_call=None):
        self.responses = responses
        self.fail_on_call = fail_on_call
        self.calls = []

    def transcribe(self, audio, **options):
        call = len(self.calls) + 1
        self.calls.append((audio, options))
        if self.fail_on_call == call:
            raise RuntimeError("injected item failure")
        return [SimpleNamespace(text=" ".join(self.responses[call - 1]))]


class TranscriptionWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.directory = Path(self.temporary.name)
        (self.directory / "tracks").mkdir()
        source = self.directory / "tracks" / "user-11.flac"
        source.write_bytes(b"not decoded")
        self.manifest = self.directory / "work-items.jsonl"
        self.results = self.directory / "results.jsonl"
        self.transcript = self.directory / "transcript.partial.txt"
        self.results.write_bytes(b"")
        self.transcript.write_bytes(b"")

    def tearDown(self):
        self.temporary.cleanup()

    def test_one_model_load_chronological_ranges_and_matching_outputs(self):
        items = [
            make_item(1, 11, "Alice", 1_500, 2_000, None),
            make_item(2, 11, "Alice", 3_000, 3_600, "Emperor Coaltongue"),
        ]
        write_manifest(self.manifest, items)
        model = FakeModel(
            [
                [" rules discussion ", " and jokes "],
                ["in character", "out of character"],
            ]
        )
        model_loads = []
        extracted = []

        def model_factory(args):
            model_loads.append(args.model)
            return model

        def range_extractor(path, start_ms, end_ms):
            extracted.append((path, start_ms, end_ms))
            return self.directory / "range.wav"

        worker.process(
            make_args(self),
            model_factory=model_factory,
            range_extractor=range_extractor,
            vad_factory=lambda unused: self.fail(
                "disabled VAD must not analyse a range"
            ),
        )

        self.assertEqual(model_loads, ["test-model"])
        self.assertEqual(
            extracted,
            [
                (
                    (self.directory / "tracks" / "user-11.flac").resolve(),
                    1_500,
                    2_000,
                ),
                (
                    (self.directory / "tracks" / "user-11.flac").resolve(),
                    3_000,
                    3_600,
                ),
            ],
        )
        self.assertEqual(len(model.calls), 2)
        for audio, options in model.calls:
            self.assertEqual(audio, [self.directory / "range.wav"])
            self.assertEqual(options, {
                "batch_size": 1,
                "return_hypotheses": True,
                "verbose": False,
            })
        results = [
            json.loads(line)
            for line in self.results.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual([result["sequence"] for result in results], [1, 2])
        self.assertEqual(results[0]["text"], "rules discussion and jokes")
        self.assertEqual(
            results[1]["text"], "in character out of character"
        )
        self.assertIsNone(results[0]["character"])
        self.assertEqual(results[1]["character"], "Emperor Coaltongue")
        self.assertEqual(
            self.transcript.read_text(encoding="utf-8"),
            "[00:00:01] Alice: rules discussion and jokes\n"
            "[00:00:03] Alice: in character out of character\n",
        )

    def test_item_failure_retains_prior_committed_result_and_text(self):
        items = [
            make_item(1, 11, "Alice", 0, 500, None),
            make_item(2, 11, "Alice", 500, 1_000, None),
        ]
        write_manifest(self.manifest, items)
        model = FakeModel([["first"], ["never committed"]], fail_on_call=2)

        def range_extractor(path, start_ms, end_ms):
            return self.directory / "range.wav"

        with self.assertRaisesRegex(RuntimeError, "injected item failure"):
            worker.process(
                make_args(self),
                model_factory=lambda args: model,
                range_extractor=range_extractor,
            )

        results = self.results.read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(results), 1)
        self.assertEqual(json.loads(results[0])["sequence"], 1)
        self.assertEqual(
            self.transcript.read_text(encoding="utf-8"),
            "[00:00:00] Alice: first\n",
        )

    def test_range_extraction_clamps_rounded_final_frame(self):
        import numpy as np
        import soundfile as sf
        import torch
        import torchaudio

        source = self.directory / "tracks" / "user-11.flac"
        samples = np.linspace(-0.5, 0.5, 961, dtype=np.float32)
        sf.write(source, samples, 48_000, subtype="PCM_16")
        quantised, _ = sf.read(source, dtype="float32")

        ranged = worker.extract_audio_range(source, 10, 21)
        expected = torchaudio.functional.resample(
            torch.from_numpy(quantised[480:961]), 48_000, 16_000
        ).numpy()

        self.assertEqual(ranged.ndim, 1)
        self.assertEqual(len(ranged), 161)
        np.testing.assert_array_equal(ranged, expected)

    def test_range_extraction_excludes_adjacent_audio(self):
        import numpy as np
        import soundfile as sf

        source = self.directory / "tracks" / "user-11.flac"
        audio = np.ones(1440, dtype=np.float32) * 0.5
        audio[480:960] = 0
        sf.write(source, audio, 48_000, subtype="PCM_16")

        ranged = worker.extract_audio_range(source, 10, 20)
        np.testing.assert_array_equal(ranged, np.zeros(160))

    def test_materially_truncated_source_commits_no_output(self):
        write_manifest(
            self.manifest,
            [make_item(1, 11, "Alice", 0, 21, None)],
        )
        model = FakeModel([["must not be committed"]])

        class TruncatedSource:
            samplerate = 48_000
            channels = 1

            def __enter__(self):
                return self

            def __exit__(self, *unused):
                return None

            def __len__(self):
                return 900

            def seek(self, unused):
                raise AssertionError(
                    "truncated source must fail before seeking"
                )

            def read(self, unused, **options):
                raise AssertionError(
                    "truncated source must fail before reading"
                )

        fake_soundfile = SimpleNamespace(
            SoundFile=lambda unused: TruncatedSource(),
            write=lambda *unused, **options: self.fail(
                "truncated source must not be materialised"
            ),
        )
        with mock.patch.dict(sys.modules, {"soundfile": fake_soundfile}):
            with self.assertRaisesRegex(ValueError, "108 frames shorter"):
                worker.process(
                    make_args(self),
                    model_factory=lambda unused: model,
                )

        self.assertEqual(self.results.read_bytes(), b"")
        self.assertEqual(self.transcript.read_bytes(), b"")
        self.assertEqual(model.calls, [])

    def test_start_sequence_prevents_duplicate_output(self):
        items = [
            make_item(1, 11, "Alice", 0, 500, None),
            make_item(2, 11, "Alice", 500, 1_000, None),
        ]
        write_manifest(self.manifest, items)
        prior = worker.result_from_item(items[0], "already committed")
        self.results.write_text(
            json.dumps(prior, separators=(",", ":")) + "\n", encoding="utf-8"
        )
        self.transcript.write_text(
            worker.transcript_line(prior), encoding="utf-8"
        )
        model = FakeModel([["second only"]])

        def range_extractor(path, start_ms, end_ms):
            return self.directory / "range.wav"

        args = make_args(self)
        args.start_sequence = 2
        worker.process(
            args,
            model_factory=lambda unused: model,
            range_extractor=range_extractor,
        )

        results = [
            json.loads(line)
            for line in self.results.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual([result["sequence"] for result in results], [1, 2])
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(
            self.transcript.read_text(encoding="utf-8").splitlines(),
            [
                "[00:00:00] Alice: already committed",
                "[00:00:00] Alice: second only",
            ],
        )

    def test_start_sequence_advances_past_committed_empty_result(self):
        items = [
            make_item(1, 11, "Alice", 0, 500, None),
            make_item(2, 11, "Alice", 500, 1_000, None),
        ]
        write_manifest(self.manifest, items)
        prior = worker.result_from_item(items[0], "")
        self.results.write_text(
            json.dumps(prior, separators=(",", ":")) + "\n", encoding="utf-8"
        )
        model = FakeModel([["second only"]])

        def range_extractor(path, start_ms, end_ms):
            return self.directory / "range.wav"

        args = make_args(self)
        args.start_sequence = 2
        worker.process(
            args,
            model_factory=lambda unused: model,
            range_extractor=range_extractor,
        )

        results = [
            json.loads(line)
            for line in self.results.read_text(encoding="utf-8").splitlines()
        ]
        self.assertEqual([result["sequence"] for result in results], [1, 2])
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(
            self.transcript.read_text(encoding="utf-8"),
            "[00:00:00] Alice: second only\n",
        )

    def test_silero_positive_transcribes_complete_quiet_range(self):
        model, results = self.run_vad_case(True)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(model.calls[0][0], [self.directory / "complete-range"])
        self.assertEqual(results[0]["text"], "accepted speech")

    def test_silero_rejection_skips_parakeet_and_commits_empty(self):
        model, results = self.run_vad_case(False)
        self.assertEqual(model.calls, [])
        self.assertEqual(results[0]["status"], "complete")
        self.assertEqual(results[0]["text"], "")
        self.assertEqual(self.transcript.read_bytes(), b"")

    def test_default_vad_factory_loads_once_and_uses_resampled_audio(self):
        model = object()
        load = mock.Mock(return_value=model)
        timestamps = mock.Mock(side_effect=[[{"start": 0, "end": 20}], []])
        silero = SimpleNamespace(
            load_silero_vad=load,
            get_speech_timestamps=timestamps,
        )
        audio = object()
        with mock.patch.dict(sys.modules, {"silero_vad": silero}):
            analyse = worker.default_vad_factory(make_args(self))
            self.assertTrue(analyse(audio))
            self.assertFalse(analyse(audio))
        load.assert_called_once_with()
        self.assertEqual(timestamps.call_args_list, [
            mock.call(audio, model, sampling_rate=16_000),
            mock.call(audio, model, sampling_rate=16_000),
        ])

    def test_vad_inference_failure_commits_no_output(self):
        write_manifest(
            self.manifest,
            [make_item(1, 11, "Alice", 0, 1_000, None)],
        )
        model = FakeModel([["must not be committed"]])

        args = make_args(self)
        args.vad_enabled = True

        def fail_vad(unused):
            raise RuntimeError("injected VAD failure")

        with self.assertRaisesRegex(RuntimeError, "injected VAD failure"):
            worker.process(
                args,
                model_factory=lambda unused: model,
                range_extractor=lambda *unused: object(),
                vad_factory=lambda unused: fail_vad,
            )

        self.assertEqual(model.calls, [])
        self.assertEqual(self.results.read_bytes(), b"")
        self.assertEqual(self.transcript.read_bytes(), b"")

    def test_empty_decode_commits_empty_result_without_transcript_line(self):
        write_manifest(
            self.manifest, [make_item(1, 11, "Alice", 0, 1_000, None)]
        )
        model = FakeModel([["  \n  "]])
        worker.process(
            make_args(self),
            model_factory=lambda unused: model,
            range_extractor=lambda *unused: object(),
        )
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(json.loads(self.results.read_text())["text"], "")
        self.assertEqual(self.transcript.read_bytes(), b"")

    def test_vocabulary_decode_once_and_normalises_text(self):
        write_manifest(
            self.manifest, [make_item(1, 11, "Alice", 0, 1_000, None)]
        )
        args = make_args(self)
        args.hotword = ["Emperor Coaltongue", "Dragon Lance"]
        model = FakeModel([["  Emperor Coaltongue\n  speaks "]])
        factory = mock.Mock(return_value=model)
        worker.process(
            args,
            model_factory=factory,
            range_extractor=lambda *unused: object(),
        )
        factory.assert_called_once_with(args)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(
            json.loads(self.results.read_text())["text"],
            "Emperor Coaltongue speaks",
        )

    def test_completed_prefix_skips_model_and_vad_initialisation(self):
        item = make_item(1, 11, "Alice", 0, 500, None)
        write_manifest(self.manifest, [item])
        prior = worker.result_from_item(item, "already committed")
        self.results.write_text(json.dumps(prior) + "\n", encoding="utf-8")
        args = make_args(self)
        args.start_sequence = 2
        args.vad_enabled = True
        factory = mock.Mock(side_effect=AssertionError("unexpected model load"))
        worker.process(args, model_factory=factory, vad_factory=factory)
        factory.assert_not_called()

    def test_empty_manifest_skips_model_initialisation(self):
        write_manifest(self.manifest, [])
        factory = mock.Mock(side_effect=AssertionError("unexpected model load"))
        worker.process(make_args(self), model_factory=factory)
        factory.assert_not_called()

    def test_inconsistent_prefix_fails_before_loading_model(self):
        write_manifest(
            self.manifest, [make_item(1, 11, "Alice", 0, 500, None)]
        )
        args = make_args(self)
        args.start_sequence = 2
        factory = mock.Mock()
        with self.assertRaisesRegex(ValueError, "results prefix"):
            worker.process(args, model_factory=factory)
        factory.assert_not_called()

    def test_structured_result_is_synced_before_partial_text(self):
        write_manifest(
            self.manifest, [make_item(1, 11, "Alice", 0, 500, None)]
        )
        with mock.patch.object(
            worker, "append_and_sync", wraps=worker.append_and_sync
        ) as append:
            worker.process(
                make_args(self),
                model_factory=lambda unused: FakeModel([["speech"]]),
                range_extractor=lambda *unused: object(),
            )
        self.assertEqual(
            [call.args[0] for call in append.call_args_list],
            [self.results, self.transcript],
        )

    def test_decoding_config_selects_native_boosting_options(self):
        from omegaconf import OmegaConf

        for strategy, field in (
            ("malsd_batch", "beam"), ("greedy_batch", "greedy")
        ):
            with self.subTest(strategy=strategy):
                args = make_args(self)
                args.decoding_strategy = strategy
                args.hotword = ["Emperor Coaltongue", "-option"]
                model = mock.Mock()
                model.cfg.decoding = OmegaConf.create({
                    "beam": {"return_best_hypothesis": False}
                })
                worker.configure_decoding(model, args, args.hotword)
                cfg = model.change_decoding_strategy.call_args.args[0]
                self.assertEqual(cfg.strategy, strategy)
                self.assertTrue(cfg.beam.return_best_hypothesis)
                options = cfg[field]
                self.assertEqual(list(options.boosting_tree.key_phrases_list),
                                 args.hotword)
                self.assertEqual(options.boosting_tree.context_score, 1.0)
                self.assertEqual(options.boosting_tree.depth_scaling, 2.0)
                self.assertEqual(options.boosting_tree_alpha, 1.0)
                model.cfg.decoding = cfg
                worker.configure_decoding(model, args, [])
                cleared = model.change_decoding_strategy.call_args.args[0]
                self.assertIsNone(cleared[field].boosting_tree.key_phrases_list)
                self.assertEqual(cleared[field].boosting_tree_alpha, 0.0)

    def test_vad_policy_arguments(self):
        args = worker.parse_args(command_line(self))
        self.assertEqual(args.vad_detectors, ["silero"])
        self.assertEqual(args.vad_min_votes, 1)
        options = [
            "--vad-detector", "silero",
            "--vad-detector", "marblenet",
            "--vad-detector", "firered",
            "--vad-min-votes", "2",
        ]
        args = worker.parse_args(command_line(self) + options)
        self.assertEqual(args.vad_detectors, ["silero", "marblenet", "firered"])
        self.assertEqual(args.vad_min_votes, 2)

        for extra in (
            ["--vad-detector", "unknown"],
            ["--vad-detector", "silero", "--vad-detector", "silero"],
            ["--vad-min-votes", "2"],
        ):
            with self.subTest(extra=extra), mock.patch("sys.stderr"):
                with self.assertRaises(SystemExit):
                    worker.parse_args(command_line(self) + extra)

    def test_invalid_boost_arguments_are_rejected(self):
        for flag in ("--context-score", "--depth-scaling", "--boosting-tree-alpha"):
            for value in ("-0.01", "nan", "inf", "-inf"):
                with self.subTest(flag=flag, value=value), mock.patch("sys.stderr"):
                    arguments = command_line(self)
                    arguments[arguments.index(flag) + 1] = value
                    with self.assertRaises(SystemExit):
                        worker.parse_args(arguments)

    def run_vad_case(self, speech_detected):
        write_manifest(
            self.manifest,
            [make_item(1, 11, "Alice", 0, 1_000, None)],
        )
        model = FakeModel([["accepted speech"]])
        audio = self.directory / "complete-range"
        analyser = mock.Mock(return_value=speech_detected)
        vad_factory = mock.Mock(return_value=analyser)
        args = make_args(self)
        args.vad_enabled = True
        worker.process(
            args,
            model_factory=lambda unused: model,
            range_extractor=lambda *unused: audio,
            vad_factory=vad_factory,
        )
        vad_factory.assert_called_once_with(args)
        analyser.assert_called_once_with(audio)
        results = [
            json.loads(line)
            for line in self.results.read_text(encoding="utf-8").splitlines()
        ]
        return model, results

    def test_malformed_manifest_and_worker_failure_return_nonzero(self):
        self.manifest.write_text('{"format":1}\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected schema"):
            worker.load_manifest(self.manifest)

        with mock.patch.object(
            worker, "process", side_effect=RuntimeError("boom")
        ):
            self.assertEqual(worker.main(command_line(self)), 1)

    def test_current_participant_metadata_is_preserved_in_results(self):
        item = make_current_item(
            1, 11, "Tromador", "Stefan", "Tromador", "chair", 0, 500
        )
        write_manifest(self.manifest, [item])

        def range_extractor(path, start_ms, end_ms):
            return self.directory / "range.wav"

        worker.process(
            make_args(self),
            model_factory=lambda args: FakeModel([["Welcome"]]),
            range_extractor=range_extractor,
            vad_factory=lambda unused: self.fail(
                "disabled VAD must not analyse a range"
            ),
        )

        result = json.loads(self.results.read_text(encoding="utf-8"))
        self.assertEqual(result["format"], 2)
        self.assertEqual(result["discord_name"], "Tromador")
        self.assertEqual(result["name"], "Stefan")
        self.assertEqual(result["speaker"], "Tromador")
        self.assertEqual(result["role"], "chair")
        self.assertNotIn("character", result)

    def test_current_speaker_must_match_retained_name_provenance(self):
        item = make_current_item(
            1,
            11,
            "Tromador",
            "Stefan",
            "Entirely Different Person",
            "chair",
            0,
            500,
        )
        write_manifest(self.manifest, [item])

        with self.assertRaisesRegex(
            ValueError, "invalid work item sequence 1"
        ):
            worker.load_manifest(self.manifest)


def make_item(sequence, user_id, speaker, start_ms, end_ms, character):
    return {
        "format": 1,
        "id": f"session-test:{sequence:06d}",
        "session_id": "session-test",
        "sequence": sequence,
        "discord_user_id": str(user_id),
        "speaker": speaker,
        "role": "player",
        "character": character,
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
        "".join(json.dumps(item) + "\n" for item in items), encoding="utf-8"
    )


def make_args(test):
    return argparse.Namespace(
        config=test.directory / "echoscribe.toml",
        session=test.directory,
        manifest=test.manifest,
        results=test.results,
        transcript=test.transcript,
        start_sequence=1,
        model="test-model",
        device="cpu",
        decoding_strategy="malsd_batch",
        beam_size=5,
        vad_enabled=False,
        vad_detectors=["silero"],
        vad_min_votes=1,
        context_score=1.0,
        depth_scaling=2.0,
        boosting_tree_alpha=1.0,
        hotword=[],
    )


def command_line(test):
    args = make_args(test)
    return [
        "--config",
        str(args.config),
        "--session",
        str(args.session),
        "--manifest",
        str(args.manifest),
        "--results",
        str(args.results),
        "--transcript",
        str(args.transcript),
        "--start-sequence",
        str(args.start_sequence),
        "--model",
        args.model,
        "--device",
        args.device,
        "--decoding-strategy",
        args.decoding_strategy,
        "--beam-size",
        str(args.beam_size),
        "--vad-enabled",
        "true" if args.vad_enabled else "false",
        "--context-score",
        str(args.context_score),
        "--depth-scaling",
        str(args.depth_scaling),
        "--boosting-tree-alpha",
        str(args.boosting_tree_alpha),
    ]


if __name__ == "__main__":
    unittest.main()
