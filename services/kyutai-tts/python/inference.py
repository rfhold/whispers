"""Adapter to pinned Moshi DSM TTS state machine and LMGen, not legacy Rust TTS."""

from contextlib import ExitStack

from protocol import Words
from devices import select_device


class Inference:
    def __init__(self, root, threads, device="cpu"):
        import torch

        self.device = select_device(torch, device)
        from moshi.models import loaders
        from moshi.models.tts import TTSModel

        torch.set_num_threads(threads)
        torch.set_num_interop_threads(1)
        self.torch = torch
        checkpoint = loaders.CheckpointInfo.from_hf_repo(
            "kyutai/tts-1.6b-en_fr", config_path=root / "config.json",
            moshi_weights=root / "lm.safetensors", mimi_weights=root / "mimi.safetensors",
            tokenizer=root / "tokenizer.model")
        self.model = TTSModel.from_checkpoint_info(
            checkpoint, device=self.device, dtype=torch.float32, n_q=24, cfg_coef=2.0,
            temp=0.6, initial_padding=2, max_padding=8, final_padding=4)
        self.cfg_is_no_text = not bool(self.model.valid_cfg_conditionings)
        cfg = None
        if not self.cfg_is_no_text:
            cfg = self.model.cfg_coef
            self.model.cfg_coef = 1.0
        self.attributes = self.model.make_condition_attributes([root / "voice.safetensors"], cfg_coef=cfg)
        if self.model.mimi.sample_rate != 24000 or self.model.multistream:
            raise ValueError("unsupported checkpoint architecture")
        self.stack = None

    def start(self):
        from moshi.models.lm import LMGen
        from moshi.models.tts import _make_null

        torch, model = self.torch, self.model
        if self.stack is not None:
            raise ValueError("session already active")
        self.words = Words()
        self.first = True
        self.complete = False
        self.offset = 0
        self.steps = 0
        self.state = model.machine.new_state([])
        attrs = [self.attributes]
        if model.cfg_coef != 1.0:
            attrs += _make_null(attrs)
        self.stack = ExitStack()
        self.stack.enter_context(torch.inference_mode())
        condition = model.lm.condition_provider.prepare_and_provide(attrs)
        model.lm.dep_q = model.n_q
        self.generator = LMGen(
            model.lm, temp=model.temp, temp_text=model.temp, cfg_coef=model.cfg_coef,
            condition_tensors=condition, on_text_hook=self.on_text, on_audio_hook=self.on_audio,
            cfg_is_no_text=self.cfg_is_no_text)
        self.stack.enter_context(self.generator.streaming(1))
        self.stack.enter_context(model.mimi.streaming(1))
        self.input = torch.full((1, model.lm.n_q - model.lm.dep_q, 1),
                                model.machine.token_ids.zero, dtype=torch.long, device=self.device)
        self.no_audio = torch.full((1, model.lm.dep_q, 1), model.machine.token_ids.zero,
                                   dtype=torch.long, device=self.device)

    def on_text(self, tokens):
        token, _ = self.model.machine.process(self.offset, self.state, tokens.item())
        tokens[:] = token

    def on_audio(self, tokens):
        for q in range(tokens.shape[1]):
            if self.offset < self.model.lm.delays[q + 1] + self.model.delay_steps:
                tokens[:, q] = self.model.machine.token_ids.zero

    def step(self, text, end, max_steps):
        from moshi.models.tts import Entry

        if self.complete and (text or end):
            raise ValueError("input after finalization")
        for word in self.words.push(text, final=end):
            tokens = self.model.tokenizer.encode(word)
            if self.first:
                if self.model.multi_speaker:
                    tokens.insert(0, self.model.machine.token_ids.main)
                self.first = False
            self.state.entries.append(Entry(tokens, word, padding=0))
        self.complete |= end
        if self.complete and self.first:
            self.finish()
            return "done", b""
        if not self.complete:
            lookahead = self.model.machine.second_stream_ahead
            if sum(bool(e.tokens) for e in self.state.entries) < lookahead + 1:
                return "waiting", b""
        end_step = self.state.end_step
        if end_step is not None and self.offset >= (
                end_step + self.model.delay_steps + self.model.final_padding + self.generator.max_delay):
            self.finish()
            return "done", b""
        if self.steps >= max_steps:
            raise ValueError("generation budget exceeded")
        self.steps += 1
        offset = self.offset
        frame = self.generator.step(
            self.input, depformer_replace_tokens=self.no_audio if offset < self.model.delay_steps else None)
        self.offset += 1
        pcm = b""
        if frame is not None and offset - self.generator.max_delay >= self.model.delay_steps:
            if (frame[:, 1:] < 0).any():
                raise ValueError("incomplete audio frame")
            audio = self.model.mimi.decode(frame[:, 1:]).clamp(-1, 1)
            pcm = (audio[0, 0].float().cpu().numpy() * 32767).astype("<i2").tobytes()
        return "audio", pcm

    def finish(self):
        self.stack.close()
        self.stack = None
