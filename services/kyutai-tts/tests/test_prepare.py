import hashlib
from pathlib import Path
import sys
import tempfile
from types import ModuleType
import unittest
from unittest.mock import patch, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))
import prepare


class PrepareTests(unittest.TestCase):
    def test_default_cache_uses_writable_model_dir_not_home(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as directory:
            root = Path(directory)
            source = root / "source.bin"
            source.write_bytes(b"artifact")
            hub = ModuleType("huggingface_hub")
            hub.hf_hub_download = Mock(return_value=str(source))
            model = root / "models"
            with patch.dict(sys.modules, {"huggingface_hub": hub}), \
                    patch.object(sys, "argv", ["prepare.py", "--model-dir", str(model)]), \
                    patch.dict(prepare.FILES, {"test.bin": ("repo", "rev", "file")}, clear=True), \
                    patch.dict(prepare.SHA256, {"test.bin": hashlib.sha256(b"artifact").hexdigest()}, clear=True):
                prepare.main()
            hub.hf_hub_download.assert_called_once_with("repo", "file", revision="rev",
                cache_dir=model / ".cache", local_files_only=False)
            (model / ".cache" / "write-probe").write_bytes(b"writable")
            self.assertTrue((model / "manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
