"""Whole-range speech admission through configurable detector voting."""

ASR_SAMPLE_RATE = 16_000
MARBLE_FRAME = 320
MARBLE_REPO = "nvidia/Frame_VAD_Multilingual_MarbleNet_v2.0"
MARBLE_FILE = "frame_vad_multilingual_marblenet_v2.0.nemo"
FIRERED_REPO = "FireRedTeam/FireRedVAD"
FIRERED_FRAME = 160
FIRERED_WINDOW = 400
DETECTORS = ("silero", "marblenet", "firered")


def validate_policy(detectors, min_votes):
    if not detectors or any(name not in DETECTORS for name in detectors):
        raise ValueError("VAD detectors must be selected from silero, marblenet, firered")
    if len(set(detectors)) != len(detectors):
        raise ValueError("VAD detectors must not be duplicated")
    if type(min_votes) is not int or not 1 <= min_votes <= len(detectors):
        raise ValueError("VAD minimum votes must be between one and detector count")


class SpeechAdmission:
    def __init__(self, analysers, min_votes):
        validate_policy(tuple(analysers), min_votes)
        self.analysers = dict(analysers)
        self.min_votes = min_votes

    def votes(self, audio):
        # Evaluate every configured detector; inference failures are not votes.
        return {name: bool(analyse(audio))
                for name, analyse in self.analysers.items()}

    def admits(self, votes):
        return sum(votes.values()) >= self.min_votes

    def __call__(self, audio):
        return self.admits(self.votes(audio))


def silero_factory(device):
    from silero_vad import get_speech_timestamps, load_silero_vad

    model = load_silero_vad()

    def analyse(audio):
        return bool(get_speech_timestamps(
            audio, model, sampling_rate=ASR_SAMPLE_RATE,
        ))

    return analyse


def marble_admission(probabilities, audio_length):
    # Match the qualified Silero-equivalent hysteresis and duration policy.
    # Positions and durations are expressed in 16 kHz samples.
    start = None
    pending_end = None
    for index, prob in enumerate(probabilities):
        position = index * MARBLE_FRAME
        if position >= audio_length:
            break
        if prob >= 0.5:
            pending_end = None
            if start is None:
                start = position
        elif prob < 0.35 and start is not None:
            if pending_end is None:
                pending_end = position
            if position - pending_end >= 1600:
                if pending_end - start > 4000:
                    return True
                start = None
                pending_end = None

    return start is not None and audio_length - start > 4000


def marble_probabilities(model, audio, device):
    import torch

    # Obtain the valid encoded length rather than interpreting padded frames.
    lengths = []

    def capture_length(module, inputs, output):
        lengths.append(int(output[1][0].item()))

    hook = model.encoder.register_forward_hook(capture_length)
    try:
        signal = torch.from_numpy(audio).unsqueeze(0).to(device)
        length = torch.tensor([signal.shape[1]], dtype=torch.long, device=device)
        with torch.inference_mode():
            logits = model(input_signal=signal, input_signal_length=length)
    finally:
        hook.remove()

    if logits.ndim != 3 or logits.shape[0] != 1 or logits.shape[2] != 2:
        raise ValueError(f"unexpected MarbleNet output: {tuple(logits.shape)}")
    if len(lengths) != 1 or not 0 < lengths[0] <= logits.shape[1]:
        raise ValueError(f"unexpected encoded length: {lengths}")

    expected = (len(audio) + MARBLE_FRAME - 1) // MARBLE_FRAME
    if abs(lengths[0] - expected) > 1:
        raise ValueError(
            f"20 ms frame assumption failed: {len(audio)} samples, "
            f"{lengths[0]} valid frames, expected {expected}"
        )

    valid = min(lengths[0], expected)
    probabilities = torch.softmax(logits[0, :valid].float(), dim=-1)[:, 1]
    if not torch.isfinite(probabilities).all():
        raise ValueError("non-finite MarbleNet probabilities")
    return probabilities.cpu().tolist()


def marblenet_factory(device):
    import torch
    from huggingface_hub import hf_hub_download
    from nemo.collections.asr.models import EncDecFrameClassificationModel
    from nemo.core.connectors.save_restore_connector import SaveRestoreConnector

    class InferenceRestoreConnector(SaveRestoreConnector):
        """Permit only the checkpoint's absent training-loss buffer."""

        def load_instance_with_state_dict(self, instance, state_dict, strict):
            if "loss.weight" not in state_dict:
                state_dict["loss.weight"] = instance.state_dict()["loss.weight"]
                print("Restoring absent training-only loss.weight buffer", flush=True)
            super().load_instance_with_state_dict(instance, state_dict, strict=True)

    checkpoint = hf_hub_download(repo_id=MARBLE_REPO, filename=MARBLE_FILE)
    device = torch.device(device)
    model = EncDecFrameClassificationModel.restore_from(
        checkpoint, map_location="cpu",
        save_restore_connector=InferenceRestoreConnector(),
    ).float().to(device).eval()
    labels = list(model.cfg.labels)
    if len(labels) != 2 or str(labels[1]).lower() not in ("speech", "1"):
        raise ValueError(f"unexpected MarbleNet class labels: {labels}")

    def analyse(audio):
        return marble_admission(
            marble_probabilities(model, audio, device), len(audio),
        )

    return analyse


def firered_factory(device):
    from pathlib import Path

    import numpy as np
    import torch
    from fireredvad import FireRedVad, FireRedVadConfig
    from huggingface_hub import snapshot_download

    device = torch.device(device)
    if device.type not in ("cpu", "cuda"):
        raise ValueError("FireRedVAD requires a CPU or CUDA device")

    checkpoint = Path(snapshot_download(
        repo_id=FIRERED_REPO,
        allow_patterns=["VAD/cmvn.ark", "VAD/model.pth.tar"],
    )) / "VAD"
    config = FireRedVadConfig(use_gpu=device.type == "cuda")
    if config.chunk_max_frame < 12000:
        raise ValueError("unexpected FireRed chunk size")

    # FireRed uses the current CUDA device internally.
    if config.use_gpu:
        with torch.cuda.device(device):
            model = FireRedVad.from_pretrained(str(checkpoint), config)
    else:
        model = FireRedVad.from_pretrained(str(checkpoint), config)

    def analyse(audio):
        # FireRed expects signed 16-bit PCM amplitude, not normalised float.
        pcm = np.clip(np.rint(audio.astype(np.float64) * 32768),
                      -32768, 32767).astype(np.int16)
        with torch.inference_mode():
            if config.use_gpu:
                with torch.cuda.device(device):
                    result, raw = model.detect((pcm, ASR_SAMPLE_RATE))
            else:
                result, raw = model.detect((pcm, ASR_SAMPLE_RATE))
        probs = raw.reshape(-1).cpu().tolist()
        expected = max(0, 1 + (len(audio) - FIRERED_WINDOW) // FIRERED_FRAME)
        if len(probs) != expected or not np.isfinite(probs).all():
            raise ValueError("invalid FireRed frame output")
        return bool(result["timestamps"])

    return analyse


def build_admission(detectors, min_votes, device):
    validate_policy(detectors, min_votes)
    factories = {
        "silero": silero_factory,
        "marblenet": marblenet_factory,
        "firered": firered_factory,
    }
    return SpeechAdmission(
        {name: factories[name](device) for name in detectors}, min_votes,
    )
