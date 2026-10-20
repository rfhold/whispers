import unittest
from pathlib import Path
import tomllib


ROOT = Path(__file__).resolve().parents[1]
REVISION = "e6a55d2722a65870ef52a6c9f6ecfc0e90f38362"


class DependencyContractTests(unittest.TestCase):
    def test_frozen_cpu_and_cuda_graphs_use_upstream_moshi(self):
        for directory, torch_version in [(ROOT, "2.8.0+cpu"), (ROOT / "python/cuda", "2.9.1+cu128")]:
            with self.subTest(directory=directory):
                manifest = tomllib.loads((directory / "pyproject.toml").read_text())
                lock = tomllib.loads((directory / "uv.lock").read_text())
                packages = {package["name"]: package for package in lock["package"]}
                source = manifest["tool"]["uv"]["sources"]["moshi"]
                self.assertEqual(source["rev"], REVISION)
                self.assertEqual(source["subdirectory"], "moshi")
                self.assertIn("moshi", manifest["project"]["dependencies"])
                self.assertEqual(packages["moshi"]["version"], "0.2.13")
                self.assertTrue(packages["moshi"]["source"]["git"].endswith("#" + REVISION))
                self.assertEqual(packages["torch"]["version"], torch_version)
                self.assertEqual(packages["sphn"]["version"], "0.2.1")
                self.assertIn("sha256:", packages["sphn"]["sdist"]["hash"])
                self.assertTrue({"bitsandbytes", "sounddevice", "aiohttp", "mlx"}.isdisjoint(packages))
                self.assertEqual(manifest["tool"]["uv"]["config-settings-package"]["sphn"]["build-args"], "--locked")


if __name__ == "__main__":
    unittest.main()
