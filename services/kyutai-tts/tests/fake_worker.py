"""Test-only worker. Never selected by a production config or image."""

import base64
import sys
from pathlib import Path
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))
from protocol import read_frame, write_frame, Words

incoming, outgoing = sys.stdin.buffer, sys.stdout.buffer
device = sys.argv[sys.argv.index("--device") + 1]
if "cuda-unavailable" in sys.argv:
    assert device == "cuda:3"
    write_frame(outgoing, {"status": "cuda_unavailable"})
    sys.exit(1)
assert device == "cpu"
write_frame(outgoing, {"status": "ready"})
if "exit-idle" in sys.argv:
    time.sleep(0.2)
    sys.exit(0)
while True:
    request = read_frame(incoming)
    if request["op"] == "start":
        words = Words()
        end = False
        bulk = False
        flood = 0
        write_frame(outgoing, {"status": "waiting"})
    else:
        text = request["text"]
        if text == "FAIL ":
            sys.exit(1)
        if text == "HANG ":
            time.sleep(60)
        tokens = words.push(text, final=request["end"])
        if end and request["end"]:
            sys.exit(1)
        end |= request["end"]
        pcm = " ".join(tokens).encode("utf-16le")
        if text == "BULK " or bulk:
            pcm = b"\x01\0" * 17500
            bulk = not bulk
        if text == "FLOOD ":
            flood = 10
        if flood:
            pcm = b"\x01\0" * 17500
            flood -= 1
        status = "done" if end else ("audio" if pcm else "waiting")
        if flood:
            status = "audio"
        write_frame(outgoing, {"status": status, "audio": base64.b64encode(pcm).decode()})
