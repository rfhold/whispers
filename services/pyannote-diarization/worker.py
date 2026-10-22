"""Single-recording offline Community-1 child process."""

import argparse
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

from artifacts import fingerprint, local_path, validate_manifest

MAX_AUDIO_BYTES = 691_200_000
MAX_OUTPUT_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 4096
MAX_SEGMENTS = 200_000
MAX_SPEAKER_BYTES = 256
SAMPLE_RATE = 24_000


class WorkerError(ValueError):
    pass


def offline_environment():
    os.environ.update({
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        "HF_DATASETS_OFFLINE": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "PYANNOTE_METRICS_ENABLED": "false",
        "OTEL_SDK_DISABLED": "true",
        "TOKENIZERS_PARALLELISM": "false",
        "HF_HUB_DISABLE_PROGRESS_BARS": "1",
    })
    for key in ("HF_TOKEN", "HUGGING_FACE_HUB_TOKEN", "PYANNOTEAI_API_KEY"):
        os.environ.pop(key, None)


def device_name(value):
    if value != "cpu" and re.fullmatch(r"cuda:(0|[1-9][0-9]{0,3})", value) is None:
        raise WorkerError("invalid device")
    return value


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise WorkerError("invalid arguments")


def arguments(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--audio", required=True, type=Path)
    parser.add_argument("--model-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--device", required=True, type=device_name)
    return parser.parse_args(argv)


def audio_size(size):
    if type(size) is not int or not 0 < size <= MAX_AUDIO_BYTES or size % 2:
        raise WorkerError("invalid audio size")
    return size / (SAMPLE_RATE * 2)


def open_audio(path):
    path = local_path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise WorkerError("invalid audio file")
        duration = audio_size(info.st_size)
        stream = os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise
    return stream, duration


def write_output(output, rows, duration):
    output = local_path(output)
    if output.exists() or not output.parent.is_dir():
        raise WorkerError("output unavailable")
    fd, temporary = tempfile.mkstemp(prefix=".diarization-", suffix=".ndjson", dir=output.parent)
    temporary = Path(temporary)
    promoted = False
    try:
        previous_end = 0.0
        total = 0
        with os.fdopen(fd, "wb") as stream:
            for index, (start, end, speaker) in enumerate(rows):
                if index >= MAX_SEGMENTS:
                    raise WorkerError("too many segments")
                if (not isinstance(start, (int, float)) or isinstance(start, bool)
                        or not isinstance(end, (int, float)) or isinstance(end, bool)
                        or not math.isfinite(start) or not math.isfinite(end)
                        or not 0 <= start < end <= duration or start < previous_end):
                    raise WorkerError("invalid timeline")
                if (not isinstance(speaker, str) or not speaker.strip()
                        or len(speaker.encode("utf-8")) > MAX_SPEAKER_BYTES
                        or any(ord(char) < 32 or ord(char) == 127 for char in speaker)):
                    raise WorkerError("invalid speaker")
                line = (json.dumps({"start": float(start), "end": float(end), "speaker": speaker},
                                   ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")
                total += len(line)
                if len(line) > MAX_LINE_BYTES or total > MAX_OUTPUT_BYTES:
                    raise WorkerError("output too large")
                stream.write(line)
                previous_end = end
            stream.flush()
            os.fsync(stream.fileno())
        # Same-filesystem link is atomic and refuses to overwrite any existing path.
        os.link(temporary, output)
        promoted = True
        temporary.unlink()
    except BaseException:
        if promoted:
            output.unlink(missing_ok=True)
        raise
    finally:
        temporary.unlink(missing_ok=True)


def infer(stream, model_dir, device):
    import numpy as np
    import torch
    from scipy.signal import resample_poly
    from pyannote.audio import Pipeline

    target = torch.device(device)
    if target.type == "cuda" and (not torch.cuda.is_available()
                                  or target.index >= torch.cuda.device_count()):
        raise WorkerError("CUDA unavailable")
    before = os.fstat(stream.fileno())
    waveform = np.fromfile(stream, dtype="<i2", count=before.st_size // 2)
    if (waveform.size != before.st_size // 2 or stream.read(1)
            or fingerprint(before) != fingerprint(os.fstat(stream.fileno()))):
        raise WorkerError("audio changed")
    waveform = waveform.astype(np.float32) / np.float32(32768.0)
    waveform = resample_poly(waveform, 2, 3)
    pipeline = Pipeline.from_pretrained(model_dir, token=False)
    if pipeline is None:
        raise WorkerError("model unavailable")
    pipeline.to(target)
    with torch.inference_mode():
        prediction = pipeline({"waveform": torch.from_numpy(waveform).unsqueeze(0), "sample_rate": 16000})
    track = prediction.exclusive_speaker_diarization
    return ((turn.start, turn.end, speaker) for turn, _, speaker in track.itertracks(yield_label=True))


def run(args):
    offline_environment()
    device_name(args.device)
    output = local_path(args.output)
    if output.exists():
        raise WorkerError("output exists")
    with open_audio(args.audio)[0] as stream:
        duration = audio_size(os.fstat(stream.fileno()).st_size)
        model_dir = validate_manifest(args.model_dir)
        rows = infer(stream, model_dir, args.device)
        write_output(output, rows, duration)


@contextmanager
def private_output():
    """Suppress Python and native library diagnostics, including exception paths."""
    sys.stdout.flush()
    sys.stderr.flush()
    saved = (os.dup(1), os.dup(2))
    try:
        with open(os.devnull, "wb") as sink:
            os.dup2(sink.fileno(), 1)
            os.dup2(sink.fileno(), 2)
            yield
            sys.stdout.flush()
            sys.stderr.flush()
    finally:
        # Flush even after failures before restoring public descriptors.
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(saved[0], 1)
        os.dup2(saved[1], 2)
        os.close(saved[0])
        os.close(saved[1])


def main(argv=None):
    try:
        with private_output():
            run(arguments(argv))
    except (Exception, KeyboardInterrupt):
        print("diarization worker failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    status = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(status)
