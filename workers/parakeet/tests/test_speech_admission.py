import importlib.util
from pathlib import Path
import unittest
from unittest import mock


spec = importlib.util.spec_from_file_location(
    "speech_admission", Path(__file__).resolve().parents[1] / "speech_admission.py",
)
vad = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vad)


class SpeechAdmissionTests(unittest.TestCase):
    def test_all_vote_combinations(self):
        for mask in range(8):
            values = [bool(mask & (1 << index)) for index in range(3)]
            for quorum in (1, 2, 3):
                with self.subTest(mask=mask, quorum=quorum):
                    analysers = {
                        name: mock.Mock(return_value=value)
                        for name, value in zip(vad.DETECTORS, values)
                    }
                    admission = vad.SpeechAdmission(analysers, quorum)
                    audio = object()
                    self.assertEqual(admission(audio), sum(values) >= quorum)
                    for analyse in analysers.values():
                        analyse.assert_called_once_with(audio)

    def test_invalid_policies(self):
        for detectors, quorum in (
            ([], 1),
            (["unknown"], 1),
            (["silero", "silero"], 1),
            (["silero"], 0),
            (["silero"], 2),
            (["silero"], True),
        ):
            with self.subTest(detectors=detectors, quorum=quorum):
                with self.assertRaises(ValueError):
                    vad.validate_policy(detectors, quorum)

    def test_only_selected_detectors_load(self):
        analyse = mock.Mock(return_value=True)
        with mock.patch.object(vad, "silero_factory", return_value=analyse) as s, \
             mock.patch.object(vad, "marblenet_factory") as m, \
             mock.patch.object(vad, "firered_factory") as f:
            admission = vad.build_admission(["silero"], 1, "cuda")
            self.assertTrue(admission(object()))
            s.assert_called_once_with("cuda")
            m.assert_not_called()
            f.assert_not_called()

    def test_detector_failure_is_not_a_negative_vote(self):
        admission = vad.SpeechAdmission({
            "silero": mock.Mock(return_value=True),
            "marblenet": mock.Mock(return_value=True),
            "firered": mock.Mock(side_effect=RuntimeError("inference failed")),
        }, 2)
        with self.assertRaisesRegex(RuntimeError, "inference failed"):
            admission(object())

    def test_marble_minimum_duration_is_strict(self):
        self.assertFalse(vad.marble_admission([0.5] * 13, 4000))
        self.assertTrue(vad.marble_admission([0.5] * 13, 4001))

    def test_marble_hysteresis_and_silence(self):
        speech = [0.5] * 13
        silence = [0.34] * 6
        self.assertTrue(vad.marble_admission(
            speech + silence, 19 * vad.MARBLE_FRAME,
        ))
        self.assertFalse(vad.marble_admission(
            [0.5] * 12 + silence, 18 * vad.MARBLE_FRAME,
        ))
        self.assertTrue(vad.marble_admission(
            [0.5] + [0.4] * 12, 13 * vad.MARBLE_FRAME,
        ))


if __name__ == "__main__":
    unittest.main()
