import json
import struct

MAX_FRAME = 65536


def read_exact(stream, size):
    result = bytearray()
    while len(result) < size:
        data = stream.read(size - len(result))
        if not data:
            raise EOFError("closed pipe")
        result.extend(data)
    return bytes(result)


def read_frame(stream):
    size = struct.unpack(">I", read_exact(stream, 4))[0]
    if not 0 < size <= MAX_FRAME:
        raise ValueError("invalid frame length")
    return json.loads(read_exact(stream, size))


def write_frame(stream, value):
    payload = json.dumps(value, separators=(",", ":")).encode()
    if not 0 < len(payload) <= MAX_FRAME:
        raise ValueError("invalid frame length")
    stream.write(struct.pack(">I", len(payload)) + payload)
    stream.flush()


class Words:
    """Carry incomplete words across transport messages, including Unicode whitespace."""

    def __init__(self):
        self.pending = ""

    def push(self, text, final=False):
        self.pending += text.replace("’", "'").replace(":", " ").replace("(", "").replace(")", "")
        parts = self.pending.split()
        if not final and self.pending and not self.pending[-1].isspace():
            self.pending = parts.pop() if parts else self.pending
        else:
            self.pending = ""
        return parts
