"""Pinned, offline-verifiable artifacts; only prepare.py may download."""

import hashlib
import json
from pathlib import Path

MODEL_REPO = "kyutai/tts-1.6b-en_fr"
MODEL_REV = "f65439609986c392cb12df63938abcc550c3fb15"
VOICE_REPO = "kyutai/tts-voices"
VOICE_REV = "323332d33f997de8394f24a193e1a76df720e01a"
MOSHI_REV = "e6a55d2722a65870ef52a6c9f6ecfc0e90f38362"
VOICE_PATH = "expresso/ex03-ex01_happy_001_channel1_334s.wav.1e68beda@240.safetensors"
FILES = {
    "config.json": (MODEL_REPO, MODEL_REV, "config.json"),
    "lm.safetensors": (MODEL_REPO, MODEL_REV, "dsm_tts_1e68beda@240.safetensors"),
    "mimi.safetensors": (MODEL_REPO, MODEL_REV, "tokenizer-e351c8d8-checkpoint125.safetensors"),
    "tokenizer.model": (MODEL_REPO, MODEL_REV, "tokenizer_spm_8k_en_fr_audio.model"),
    "voice.safetensors": (VOICE_REPO, VOICE_REV, VOICE_PATH),
    "MODEL_README.md": (MODEL_REPO, MODEL_REV, "README.md"),
    "VOICE_README.md": (VOICE_REPO, VOICE_REV, "README.md"),
}
SHA256 = {
    "config.json": "fa750c09900257f65350444bc6ff4ddbdfe8a7023f4c6428b99567e1618ffdb1",
    "lm.safetensors": "726ddadd90a080c89cbc6b217745296ef32d8e25666d30f81a09e8ae5c9e0f0c",
    "mimi.safetensors": "09b782f0629851a271227fb9d36db65c041790365f11bbe5d3d59369cf863f50",
    "tokenizer.model": "cd87dd5d17169151782ac700280ec057e5d658a9afbe238a048ea5ff318cce69",
    "voice.safetensors": "1ebdba21a44fd08e240da543cde7e551b5a23fdd9bc60fbcb5cc7679b7a4fb33",
    "MODEL_README.md": "178c71c6a02db10030a3e9b690a2ac014de433c89b5a319146b4927f965a4c4a",
    "VOICE_README.md": "47c610f38e0e0bfb4b353a2afa84a5277b748b1b808d5f77fb8ef74fb836689b",
}


def digest(path):
    result = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def verify(root):
    root = Path(root)
    manifest = json.loads((root / "manifest.json").read_text())
    if manifest["moshi_revision"] != MOSHI_REV or set(manifest["files"]) != set(FILES):
        raise ValueError("artifact manifest mismatch")
    for name, origin in FILES.items():
        entry = manifest["files"][name]
        if (entry["origin"] != list(origin) or entry["sha256"] != SHA256[name]
                or digest(root / name) != SHA256[name]):
            raise ValueError("artifact checksum mismatch")
    return root
