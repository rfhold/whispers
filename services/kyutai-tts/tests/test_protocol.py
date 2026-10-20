import io
from pathlib import Path
import struct
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))
from protocol import MAX_FRAME, Words, read_frame, write_frame


class ProtocolTests(unittest.TestCase):
    def test_frames(self):
        buffer = io.BytesIO()
        write_frame(buffer, {"text": "bounded"})
        buffer.seek(0)
        self.assertEqual(read_frame(buffer), {"text": "bounded"})
        with self.assertRaises(ValueError):
            read_frame(io.BytesIO(struct.pack(">I", MAX_FRAME + 1)))
        with self.assertRaises(EOFError):
            read_frame(io.BytesIO(b"\0\0\0\x10{}"))

    def test_partial_words_and_terminal_word(self):
        words = Words()
        self.assertEqual(words.push("Hel"), [])
        self.assertEqual(words.push("lo world\u2003fin"), ["Hello", "world"])
        self.assertEqual(words.push("al", final=True), ["final"])
        self.assertEqual(words.pending, "")

    def test_whitespace_and_normalization(self):
        words = Words()
        self.assertEqual(words.push("  a:b (c) ’d’ "), ["a", "b", "c", "'d'"])


if __name__ == "__main__":
    unittest.main()
