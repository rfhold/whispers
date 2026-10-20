import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))
import artifacts


class ArtifactTests(unittest.TestCase):
    def test_manifest_and_source_pinned_hash_both_required(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as directory:
            root = Path(directory)
            (root / "test.bin").write_bytes(b"verified")
            expected = hashlib.sha256(b"verified").hexdigest()
            origin = ("repo", "revision", "file")
            manifest = {"moshi_revision": artifacts.MOSHI_REV,
                        "files": {"test.bin": {"origin": list(origin), "sha256": expected}}}
            (root / "manifest.json").write_text(json.dumps(manifest))
            with patch.dict(artifacts.FILES, {"test.bin": origin}, clear=True), \
                    patch.dict(artifacts.SHA256, {"test.bin": expected}, clear=True):
                self.assertEqual(artifacts.verify(root), root)
                (root / "test.bin").write_bytes(b"tampered")
                with self.assertRaises(ValueError):
                    artifacts.verify(root)
                manifest["files"]["test.bin"]["sha256"] = hashlib.sha256(b"tampered").hexdigest()
                (root / "manifest.json").write_text(json.dumps(manifest))
                with self.assertRaises(ValueError):
                    artifacts.verify(root)

    def test_missing_artifacts_fail_offline(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as directory:
            with self.assertRaises(FileNotFoundError):
                artifacts.verify(directory)


if __name__ == "__main__":
    unittest.main()
