"""Explicit online preparation; never called by the offline worker."""

import ctypes
import json
import os
from pathlib import Path
import shutil
import stat
import sys
import tempfile

from artifacts import ARTIFACTS, BUNDLED, MANIFEST, MODEL, REVISION, build_manifest, local_path, validate_manifest
from worker import Parser, WorkerError, private_output


def promote_directory(source, destination):
    """Publish without replacing an existing artifact directory."""
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "linux":
        rename = libc.renameat2
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        result = rename(-100, os.fsencode(source), -100, os.fsencode(destination), 1)
    elif sys.platform == "darwin":
        rename = libc.renamex_np
        rename.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        result = rename(os.fsencode(source), os.fsencode(destination), 4)
    else:
        raise WorkerError("unsupported preparation platform")
    if result != 0:
        raise OSError(ctypes.get_errno(), "artifact promotion failed")


def discard_stage(stage):
    for directory, dirs, files in os.walk(stage):
        os.chmod(directory, 0o700)
    shutil.rmtree(stage)


def prepare(destination, cache_dir, downloader=None):
    destination = local_path(destination)
    cache_dir = local_path(cache_dir)
    if destination.exists() or not destination.parent.is_dir():
        raise WorkerError("artifact destination unavailable")
    cache_dir.mkdir(parents=True, exist_ok=True)
    if downloader is None:
        # Authentication and gated-access acceptance are the operator's responsibility.
        from huggingface_hub import snapshot_download
        downloader = snapshot_download
    stage = Path(tempfile.mkdtemp(prefix=".community-1-", dir=destination.parent))
    try:
        snapshot = Path(downloader(repo_id=MODEL, revision=REVISION,
                                   allow_patterns=list(ARTIFACTS), cache_dir=str(cache_dir)))
        for name in ARTIFACTS:
            source = snapshot / name
            if not stat.S_ISREG(source.stat().st_mode):
                raise WorkerError("invalid snapshot file")
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        for name in BUNDLED:
            target = stage / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(__file__).parent / name, target)
        manifest = build_manifest(stage)
        (stage / MANIFEST).write_text(json.dumps(manifest, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        validate_manifest(stage)
        for directory, dirs, files in os.walk(stage):
            for name in files:
                path = Path(directory) / name
                with path.open("rb") as stream:
                    os.fsync(stream.fileno())
                path.chmod(0o444)
        for directory, dirs, files in os.walk(stage, topdown=False):
            Path(directory).chmod(0o555)
        promote_directory(stage, destination)
    finally:
        if stage.exists():
            discard_stage(stage)


def arguments(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--model-dir", required=True, type=Path)
    parser.add_argument("--cache-dir", required=True, type=Path)
    parser.add_argument("--gated-access-confirmed", action="store_true", required=True,
                        help="operator has already accepted gated access on Hugging Face")
    return parser.parse_args(argv)


def main(argv=None):
    try:
        with private_output():
            args = arguments(argv)
            os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
            os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
            prepare(args.model_dir, args.cache_dir)
    except (Exception, KeyboardInterrupt):
        print("diarization preparation failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    status = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(status)
