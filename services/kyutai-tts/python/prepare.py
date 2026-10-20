"""Explicit preparation. Serving never calls this module."""

import argparse
import json
from pathlib import Path
import shutil

from artifacts import FILES, MOSHI_REV, SHA256, digest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model-dir", required=True, type=Path)
    parser.add_argument("--cache-dir", type=Path)
    parser.add_argument("--local-files-only", action="store_true")
    args = parser.parse_args()
    from huggingface_hub import hf_hub_download

    args.model_dir.mkdir(parents=True, exist_ok=True)
    if (args.model_dir / "manifest.json").exists():
        raise SystemExit("model-dir already prepared; choose a new directory")
    cache_dir = args.cache_dir if args.cache_dir is not None else args.model_dir / ".cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"moshi_revision": MOSHI_REV, "files": {}}
    for name, (repo, rev, remote) in FILES.items():
        source = hf_hub_download(repo, remote, revision=rev, cache_dir=cache_dir,
                                 local_files_only=args.local_files_only)
        destination = args.model_dir / name
        shutil.copyfile(source, destination)
        checksum = digest(destination)
        if checksum != SHA256[name]:
            raise SystemExit("pinned artifact checksum mismatch")
        manifest["files"][name] = {"origin": [repo, rev, remote], "sha256": checksum}
    (args.model_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    main()
