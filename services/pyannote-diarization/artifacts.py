"""Pinned Community-1 artifact inventory. No inference imports."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat

MODEL = "pyannote/speaker-diarization-community-1"
REVISION = "3533c8cf8e369892e6b79ff1bf80f7b0286a54ee"
MANIFEST = "manifest.json"
MAX_MANIFEST_BYTES = 65536
# SHA256 of the public upstream snapshot, not of experiment outputs.
ARTIFACTS = {
    "config.yaml": "5ce2bfa9a938dc132cec1172592d65173cbb8f444ea1e4133f10f9391de155be",
    "README.md": "2db91f9265bd81f1653ff088b5bff22bf6aebebea03328513af65501643f8a31",
    "embedding/README.md": "fa9e5105ae95edb231d841476cdb91eef4be0621c372ed4f7d3421294b5f8ad7",
    "plda/README.md": "e1316dbbeb3261431478d48ceebbd4bba395c3587e7b80c254dbab00f1209d0a",
    "segmentation/pytorch_model.bin": "7ad24338d844fb95985486eb1a464e32d229f6d7a03c9abe60f978bacf3f816e",
    "embedding/pytorch_model.bin": "6f10ff60898a1d185fa22e1d11e0bfa8a92efec811f11bca48cb8cafebefd929",
    "plda/plda.npz": "9b77bcd840692710dd3496f62ecfeed8d8e5f002fd991b785079b244eab7d255",
    "plda/xvec_transform.npz": "325f1ce8e48f7e55e9c8aa47e05d2766b7c48c4b25b8de8dd751e7a4cc5fbe8f",
}
BUNDLED = {
    "licenses/CC-BY-4.0.txt": "2a7aae45cdb0374a16b3bde4c2c63cdadd3d30bac6d1d7fdf75a2d264e14c56c",
    "ATTRIBUTION.md": "94919696dcefc0140fa93b7c8622fc68db629206dc1d7a45f4dfed6eb0f9ee66",
}
INVENTORY = ARTIFACTS | BUNDLED


class InvalidArtifact(ValueError):
    pass


def local_path(path):
    """Require real directory ancestors, not symlink aliases or URL syntax."""
    path = Path(path).absolute()
    if "://" in str(path):
        raise InvalidArtifact("not a local path")
    for part in [*reversed(path.parents), path]:
        if part.is_symlink():
            raise InvalidArtifact("symlink path")
    return path


def relative_path(name):
    if not isinstance(name, str):
        raise InvalidArtifact("invalid path")
    path = PurePosixPath(name)
    if not name or path.is_absolute() or ".." in path.parts or str(path) != name or "\\" in name:
        raise InvalidArtifact("invalid path")
    return path


def fingerprint(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def open_regular(path):
    path = local_path(path)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise InvalidArtifact("not a regular file")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def digest(path):
    path = local_path(path)
    with open_regular(path) as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise InvalidArtifact("not a regular file")
        value = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
        if fingerprint(before) != fingerprint(os.fstat(stream.fileno())):
            raise InvalidArtifact("artifact changed")
    if fingerprint(before) != fingerprint(path.lstat()):
        raise InvalidArtifact("artifact replaced")
    return value.hexdigest(), before.st_size


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidArtifact("duplicate manifest key")
        result[key] = value
    return result


def build_manifest(root, inventory=None):
    inventory = INVENTORY if inventory is None else inventory
    files = {}
    for name, expected in inventory.items():
        relative_path(name)
        actual, size = digest(Path(root) / name)
        if actual != expected:
            raise InvalidArtifact("artifact hash mismatch")
        files[name] = {"sha256": actual, "bytes": size}
    return {"format": 1, "model": MODEL, "revision": REVISION, "files": files}


def validate_manifest(root, inventory=None):
    inventory = INVENTORY if inventory is None else inventory
    root = local_path(root)
    if not root.is_dir():
        raise InvalidArtifact("missing artifact directory")
    manifest_path = local_path(root / MANIFEST)
    with open_regular(manifest_path) as stream:
        data = stream.read(MAX_MANIFEST_BYTES + 1)
    if len(data) > MAX_MANIFEST_BYTES:
        raise InvalidArtifact("manifest too large")
    manifest = json.loads(data, object_pairs_hook=unique_object)
    if (not isinstance(manifest, dict) or set(manifest) != {"format", "model", "revision", "files"}
            or type(manifest["format"]) is not int or manifest["format"] != 1
            or manifest["model"] != MODEL or manifest["revision"] != REVISION
            or not isinstance(manifest["files"], dict)):
        raise InvalidArtifact("invalid manifest identity")
    for name in manifest["files"]:
        relative_path(name)
    if set(manifest["files"]) != set(inventory):
        raise InvalidArtifact("invalid artifact inventory")
    for name, entry in manifest["files"].items():
        if (not isinstance(entry, dict) or set(entry) != {"sha256", "bytes"}
                or type(entry["bytes"]) is not int or entry["bytes"] <= 0
                or entry["sha256"] != inventory[name]):
            raise InvalidArtifact("invalid artifact entry")
    expected_files = set(inventory) | {MANIFEST}
    expected_dirs = {"."}
    for name in expected_files:
        expected_dirs.update(str(p) for p in PurePosixPath(name).parents)
    for directory, dirs, files in os.walk(root, followlinks=False):
        relative = Path(directory).relative_to(root).as_posix()
        if relative not in expected_dirs:
            raise InvalidArtifact("unexpected directory")
        for name in dirs + files:
            path = Path(directory) / name
            if path.is_symlink():
                raise InvalidArtifact("symlink artifact")
            if path.is_file() and path.relative_to(root).as_posix() not in expected_files:
                raise InvalidArtifact("unexpected file")
            if not path.is_dir() and not path.is_file():
                raise InvalidArtifact("special artifact")
    actual = build_manifest(root, inventory)
    if manifest != actual:
        raise InvalidArtifact("manifest mismatch")
    return root
