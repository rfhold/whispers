import contextlib
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))
from devices import CudaUnavailable, parse_device, select_device
from inference import Inference


def fake_torch(available=True, arches="sm_80 sm_90 sm_100 sm_120"):
    return SimpleNamespace(
        cuda=SimpleNamespace(is_available=Mock(return_value=available),
                             device_count=Mock(return_value=2),
                             get_device_capability=Mock(return_value=(8, 6)),
                             set_device=Mock()),
        _C=SimpleNamespace(_cuda_getArchFlags=Mock(return_value=arches)))


class Devices(unittest.TestCase):
    def test_parse(self):
        for value in ("cpu", "cuda:0", "cuda:12", "cuda:4294967295"):
            self.assertEqual(parse_device(value), value)
        for value in ("cuda", "cuda:-1", "cuda:+1", "cuda:01", "cuda:4294967296", "mps", "CPU"):
            with self.assertRaises(ValueError):
                parse_device(value)

    def test_cpu_default_does_not_probe_cuda(self):
        torch = fake_torch(available=False)
        self.assertEqual(select_device(torch, "cpu"), "cpu")
        torch.cuda.is_available.assert_not_called()

    def test_ampere_minor_binary_compatibility(self):
        torch = fake_torch()
        self.assertEqual(select_device(torch, "cuda:1"), "cuda:1")
        torch.cuda.set_device.assert_called_once_with(1)

    def test_cuda_is_required(self):
        for torch, device in ((fake_torch(False), "cuda:0"),
                              (fake_torch(), "cuda:2"),
                              (fake_torch(arches="sm_90 sm_100"), "cuda:0")):
            with self.assertRaises(CudaUnavailable):
                select_device(torch, device)
            torch.cuda.set_device.assert_not_called()

    def test_model_and_input_device(self):
        for device in ("cpu", "cuda:1"):
            torch = fake_torch()
            torch.set_num_threads = Mock()
            torch.set_num_interop_threads = Mock()
            torch.float32, torch.long = "float32", "long"
            torch.inference_mode = contextlib.nullcontext
            torch.full = Mock()
            model = Mock()
            model.valid_cfg_conditionings = []
            model.cfg_coef = 1.0
            model.mimi.sample_rate = 24000
            model.multistream = False
            model.lm.n_q, model.n_q = 32, 24
            model.mimi.streaming.return_value = contextlib.nullcontext()
            generator = Mock()
            generator.streaming.return_value = contextlib.nullcontext()
            factory = Mock(return_value=model)
            modules = {
                "torch": torch,
                "moshi": SimpleNamespace(),
                "moshi.models": SimpleNamespace(loaders=Mock()),
                "moshi.models.tts": SimpleNamespace(TTSModel=SimpleNamespace(from_checkpoint_info=factory),
                                                     _make_null=Mock()),
                "moshi.models.lm": SimpleNamespace(LMGen=Mock(return_value=generator)),
            }
            with patch.dict(sys.modules, modules):
                inference = Inference(Path("unused"), 4, device=device)
                self.assertEqual(factory.call_args.kwargs["device"], device)
                self.assertEqual(factory.call_args.kwargs["dtype"], "float32")
                self.assertEqual(factory.call_args.kwargs["n_q"], 24)
                inference.start()
                self.assertEqual(torch.full.call_count, 2)
                for call in torch.full.call_args_list:
                    self.assertEqual(call.kwargs["device"], device)
                model.lm.condition_provider.prepare_and_provide.assert_called_once()
                inference.finish()

    def test_decoded_audio_exports_on_cpu(self):
        class Tensor:
            def __init__(self):
                self.on_cpu = False

            def __getitem__(self, key):
                return self

            def __lt__(self, value):
                return SimpleNamespace(any=lambda: False)

            def clamp(self, low, high):
                return self

            def float(self):
                return self

            def cpu(self):
                self.on_cpu = True
                return self

            def numpy(self):
                assert self.on_cpu
                return self

            def __mul__(self, value):
                return self

            def astype(self, dtype):
                assert dtype == "<i2"
                return self

            def tobytes(self):
                return b"\x01\x00"

        inference = Inference.__new__(Inference)
        inference.complete, inference.first = False, False
        inference.words = SimpleNamespace(push=lambda text, final: [])
        inference.state = SimpleNamespace(entries=[], end_step=None)
        inference.steps, inference.offset = 0, 10
        frame, audio = Tensor(), Tensor()
        inference.model = SimpleNamespace(delay_steps=0, mimi=SimpleNamespace(decode=lambda frame: audio))
        inference.generator = SimpleNamespace(max_delay=0, step=Mock(return_value=frame))
        inference.input, inference.no_audio = object(), object()
        with patch.dict(sys.modules, {"moshi.models.tts": SimpleNamespace(Entry=Mock())}):
            self.assertEqual(inference.step("", True, 100), ("audio", b"\x01\x00"))
        self.assertTrue(audio.on_cpu)


if __name__ == "__main__":
    unittest.main()
