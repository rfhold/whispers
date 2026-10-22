import argparse
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import artifacts
import prepare
import worker


class LocalTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.output = self.root / "result.ndjson"

    def assert_clean(self):
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".diarization-*")), [])


class AudioTests(LocalTest):
    def test_sizes_and_limit(self):
        self.assertEqual(worker.audio_size(worker.MAX_AUDIO_BYTES), 14400)
        self.assertEqual(worker.audio_size(48000), 1)
        for size in (0, -2, 1, 48001, worker.MAX_AUDIO_BYTES + 2, True, 2.0):
            with self.subTest(size=size), self.assertRaises(worker.WorkerError):
                worker.audio_size(size)

    def test_regular_audio_only(self):
        audio = self.root / "audio.pcm"
        audio.write_bytes(b"\x00\x00")
        stream, duration = worker.open_audio(audio)
        with stream:
            self.assertEqual(duration, 1 / 24000)
        link = self.root / "alias"
        link.symlink_to(audio)
        with self.assertRaises(artifacts.InvalidArtifact):
            worker.open_audio(link)
        with self.assertRaises(worker.WorkerError):
            worker.open_audio(self.root)

    def test_device_and_arguments(self):
        for device in ("cpu", "cuda:0", "cuda:12"):
            self.assertEqual(worker.device_name(device), device)
        for device in ("cuda", "cuda:-1", "cuda:00", "cuda:1/", "mps", "auto", "https://cpu"):
            with self.subTest(device=device), self.assertRaises(worker.WorkerError):
                worker.device_name(device)
        with self.assertRaises(worker.WorkerError):
            worker.arguments([])
        with self.assertRaises(worker.WorkerError):
            worker.arguments(["--audio", "x", "--model-dir", "y", "--output", "z", "--device", "cpu", "--extra"])


class TimelineTests(LocalTest):
    def test_success_atomic_and_silence(self):
        def rows():
            self.assertFalse(self.output.exists())
            yield 0, 1, "SPEAKER_00"
            self.assertFalse(self.output.exists())
            yield 1, 2, "SPEAKER_00"
        worker.write_output(self.output, rows(), 2)
        rows = [json.loads(line) for line in self.output.read_text().splitlines()]
        self.assertEqual(rows[-1], {"start": 1.0, "end": 2.0, "speaker": "SPEAKER_00"})
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        self.output.unlink()
        worker.write_output(self.output, [], 2)
        self.assertEqual(self.output.read_bytes(), b"")

    def test_invalid_timeline_discards_all(self):
        cases = [(-1, 1, "a"), (0, 0, "a"), (1, 0, "a"), (0, 3, "a"),
                 (float("nan"), 1, "a"), (0, float("inf"), "a"),
                 (True, 1, "a"), ("0", 1, "a"), (0, 1, ""), (0, 1, " "),
                 (0, 1, "x" * 257), (0, 1, "bad\nlabel"), (0, 1, None)]
        for row in cases:
            with self.subTest(row=row), self.assertRaises((worker.WorkerError, ValueError)):
                worker.write_output(self.output, [row], 2)
            self.assert_clean()
        for rows in ([(0, 1, "a"), (0.5, 2, "b")], [(1, 2, "a"), (0, 1, "b")]):
            with self.assertRaises(worker.WorkerError):
                worker.write_output(self.output, rows, 2)
            self.assert_clean()

    def test_caps_discard_all(self):
        for key, value in (("MAX_SEGMENTS", 1), ("MAX_LINE_BYTES", 2), ("MAX_OUTPUT_BYTES", 2)):
            with patch.object(worker, key, value), self.assertRaises(worker.WorkerError):
                worker.write_output(self.output, [(0, 1, "a"), (1, 2, "b")], 2)
            self.assert_clean()

    def test_failure_cleanup_and_no_clobber(self):
        def broken():
            yield 0, 1, "a"
            raise RuntimeError("private exception")
        with self.assertRaises(RuntimeError):
            worker.write_output(self.output, broken(), 2)
        self.assert_clean()
        with patch.object(worker.os, "link", side_effect=OSError("private path")), self.assertRaises(OSError):
            worker.write_output(self.output, [], 2)
        self.assert_clean()
        self.output.write_text("existing")
        with self.assertRaises(worker.WorkerError):
            worker.write_output(self.output, [], 2)
        self.assertEqual(self.output.read_text(), "existing")

    def test_output_symlink_rejected(self):
        self.output.symlink_to(self.root / "missing")
        with self.assertRaises(artifacts.InvalidArtifact):
            worker.write_output(self.output, [], 1)


class ManifestTests(LocalTest):
    def setUp(self):
        super().setUp()
        self.model = self.root / "model"
        self.model.mkdir()
        (self.model / "component").mkdir()
        (self.model / "component/weights").write_bytes(b"fake weights")
        self.inventory = {"component/weights": hashlib.sha256(b"fake weights").hexdigest()}
        self.manifest = artifacts.build_manifest(self.model, self.inventory)
        self.save()

    def save(self):
        (self.model / artifacts.MANIFEST).write_text(json.dumps(self.manifest))

    def validate(self):
        return artifacts.validate_manifest(self.model, self.inventory)

    def test_valid_manifest(self):
        self.assertEqual(self.validate(), self.model)

    def test_identity_and_hash(self):
        original = json.loads(json.dumps(self.manifest))
        for key, value in (("revision", "wrong"), ("model", "other"), ("format", True), ("files", [])):
            self.manifest = dict(original, **{key: value})
            self.save()
            with self.subTest(key=key), self.assertRaises(artifacts.InvalidArtifact):
                self.validate()
        self.manifest = original
        self.save()
        (self.model / "component/weights").write_bytes(b"replaced")
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()

    def test_invalid_paths(self):
        for name in ("../escape", "/absolute", "a/../b", "a//b", "a\\b", ""):
            with self.subTest(name=name), self.assertRaises(artifacts.InvalidArtifact):
                artifacts.relative_path(name)
        self.manifest["files"]["../escape"] = {"bytes": 1, "sha256": "a"}
        self.save()
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()

    def test_malformed_manifest(self):
        manifest = self.model / artifacts.MANIFEST
        for data in (b"bad json", b"[]", b'{"model":"a","model":"b"}', b" " * 65537):
            manifest.write_bytes(data)
            with self.subTest(data=data[:30]), self.assertRaises((ValueError, artifacts.InvalidArtifact)):
                self.validate()

    def test_missing_and_unexpected(self):
        (self.model / "extra").write_text("unlisted")
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()
        (self.model / "extra").unlink()
        (self.model / "empty").mkdir()
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()
        (self.model / "empty").rmdir()
        (self.model / "component/weights").unlink()
        with self.assertRaises(OSError):
            self.validate()

    def test_symlinks_and_replacement(self):
        weights = self.model / "component/weights"
        replacement = self.root / "replacement"
        replacement.write_bytes(weights.read_bytes())
        weights.unlink()
        weights.symlink_to(replacement)
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()
        weights.unlink()
        weights.write_bytes(b"fake weights")
        original = artifacts.fingerprint
        calls = 0
        def changed(info):
            nonlocal calls
            calls += 1
            return original(info) + (calls,)
        with patch.object(artifacts, "fingerprint", side_effect=changed), self.assertRaises(artifacts.InvalidArtifact):
            self.validate()

    def test_size_and_missing_entries(self):
        self.manifest["files"]["component/weights"]["bytes"] = 1
        self.save()
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()
        self.manifest["files"].clear()
        self.save()
        with self.assertRaises(artifacts.InvalidArtifact):
            self.validate()


class OfflineTests(LocalTest):
    def test_offline_before_inference_without_runtime_imports(self):
        audio = self.root / "input.pcm"
        audio.write_bytes(b"\0\0" * 24000)
        args = argparse.Namespace(audio=audio, output=self.output, model_dir=self.root / "model", device="cpu")
        def fake_infer(stream, model_dir, device):
            self.assertEqual(os.environ["HF_HUB_OFFLINE"], "1")
            self.assertEqual(os.environ["TRANSFORMERS_OFFLINE"], "1")
            self.assertEqual(os.environ["PYANNOTE_METRICS_ENABLED"], "false")
            self.assertEqual(os.environ["OTEL_SDK_DISABLED"], "true")
            self.assertNotIn("HF_TOKEN", os.environ)
            self.assertEqual(device, "cpu")
            return [(0, 1, "a")]
        with patch.dict(os.environ, {"HF_TOKEN": "secret"}), patch.object(worker, "validate_manifest", return_value=args.model_dir), patch.object(worker, "infer", side_effect=fake_infer) as inference:
            worker.run(args)
            inference.assert_called_once()
        self.assertTrue(self.output.is_file())

    def test_stock_pipeline_whole_recording_call(self):
        class Wave:
            size = 24000
            def astype(self, dtype):
                return self
            def __truediv__(self, value):
                return self
            def unsqueeze(self, axis):
                return self
        wave = Wave()
        def fromfile(stream, **kwargs):
            self.assertEqual(kwargs, {"dtype": "<i2", "count": 24000})
            stream.read()
            return wave
        np = SimpleNamespace(fromfile=fromfile, float32=float)
        resample = Mock(return_value=wave)
        target = SimpleNamespace(type="cpu", index=None)
        torch = SimpleNamespace(device=Mock(return_value=target), from_numpy=Mock(return_value=wave),
                                inference_mode=nullcontext)
        track = SimpleNamespace(itertracks=Mock(return_value=[(SimpleNamespace(start=0.0, end=1.0), None, "SPEAKER_00")]))
        pipeline = Mock(return_value=SimpleNamespace(exclusive_speaker_diarization=track))
        factory = SimpleNamespace(from_pretrained=Mock(return_value=pipeline))
        modules = {"numpy": np, "torch": torch, "scipy": SimpleNamespace(),
                   "scipy.signal": SimpleNamespace(resample_poly=resample),
                   "pyannote": SimpleNamespace(), "pyannote.audio": SimpleNamespace(Pipeline=factory)}
        audio = self.root / "input.pcm"
        audio.write_bytes(b"\0\0" * 24000)
        with patch.dict(sys.modules, modules), audio.open("rb") as stream:
            rows = list(worker.infer(stream, self.root / "model", "cpu"))
        self.assertEqual(rows, [(0.0, 1.0, "SPEAKER_00")])
        factory.from_pretrained.assert_called_once_with(self.root / "model", token=False)
        pipeline.to.assert_called_once_with(target)
        pipeline.assert_called_once_with({"waveform": wave, "sample_rate": 16000})
        resample.assert_called_once_with(wave, 2, 3)
        track.itertracks.assert_called_once_with(yield_label=True)
        factory.from_pretrained.reset_mock()
        torch.device.return_value = SimpleNamespace(type="cuda", index=0)
        torch.cuda = SimpleNamespace(is_available=Mock(return_value=False))
        with patch.dict(sys.modules, modules), audio.open("rb") as stream, self.assertRaises(worker.WorkerError):
            worker.infer(stream, self.root / "model", "cuda:0")
        factory.from_pretrained.assert_not_called()

    def test_cli_error_is_sanitized(self):
        result = subprocess.run([sys.executable, str(Path(worker.__file__)), "--private-token-value"], capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"diarization worker failed\n")

    def test_native_and_python_diagnostics_suppressed(self):
        code = "import os,worker; worker.run=lambda args: (os.write(1,b'private'),os.write(2,b'private'), (_ for _ in ()).throw(ValueError('secret'))); raise SystemExit(worker.main([]))"
        result = subprocess.run([sys.executable, "-c", code], cwd=Path(worker.__file__).parent, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr, b"diarization worker failed\n")


class PreparationTests(LocalTest):
    def test_promotion_exclusive(self):
        source = self.root / "stage"
        source.mkdir()
        (source / "manifest").write_text("complete")
        target = self.root / "model"
        prepare.promote_directory(source, target)
        self.assertTrue((target / "manifest").exists())
        source.mkdir()
        with self.assertRaises(OSError):
            prepare.promote_directory(source, target)
        self.assertTrue(source.exists())
        self.assertTrue((target / "manifest").exists())

    def test_prepare_mock_snapshot_and_bundled_hashes(self):
        source = self.root / "snapshot"
        source.mkdir()
        (source / "config.yaml").write_bytes(b"fake pinned config")
        inventory = {"config.yaml": hashlib.sha256(b"fake pinned config").hexdigest()}
        downloader = Mock(return_value=source)
        target = self.root / "prepared"
        with patch.object(prepare, "ARTIFACTS", inventory), patch.object(prepare, "BUNDLED", {}), patch.object(artifacts, "INVENTORY", inventory):
            prepare.prepare(target, self.root / "cache", downloader=downloader)
            self.assertEqual(artifacts.validate_manifest(target), target)
            self.assertEqual(target.stat().st_mode & 0o777, 0o555)
            self.assertEqual((target / "config.yaml").stat().st_mode & 0o777, 0o444)
            with self.assertRaises(worker.WorkerError):
                prepare.prepare(target, self.root / "cache", downloader=downloader)
        for name, expected in artifacts.BUNDLED.items():
            self.assertEqual(artifacts.digest(Path(prepare.__file__).parent / name)[0], expected)

    def test_failed_prepare_cleans_stage(self):
        def fail(**kwargs):
            self.assertEqual(kwargs["revision"], artifacts.REVISION)
            self.assertEqual(set(kwargs["allow_patterns"]), set(artifacts.ARTIFACTS))
            raise RuntimeError("private credential")
        with self.assertRaises(RuntimeError):
            prepare.prepare(self.root / "model", self.root / "cache", downloader=fail)
        self.assertFalse((self.root / "model").exists())
        self.assertEqual(list(self.root.glob(".community-1-*")), [])

    def test_gated_confirmation_required(self):
        with self.assertRaises(worker.WorkerError):
            prepare.arguments(["--model-dir", "x", "--cache-dir", "y"])


if __name__ == "__main__":
    unittest.main()
