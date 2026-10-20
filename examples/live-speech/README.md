# Live speech demo

A standalone Ratatui client for microphone → streaming STT → streaming TTS.
It uses native Google gRPC through the running cluster router at
`https://whispers.holdenitdown.net:443`, with normal system TLS trust.
No local model downloads, server changes, authentication, or TLS bypass.

From the repository root, with Rust 1.96:

```sh
cargo run --manifest-path examples/live-speech/Cargo.toml --release
```

On macOS, allow microphone access for your terminal in System Settings →
Privacy & Security → Microphone. On Linux, install ALSA development headers
and pkg-config (Debian/Ubuntu: `sudo apt install libasound2-dev pkg-config`).
Use an interactive terminal and working default input/output devices.
The default device configuration must use f32, i16, or u16 samples,
1–8 channels, and an 8–192 kHz sample rate; unsupported configurations fail
explicitly. Audio is downmixed to mono and statefully resampled to/from 24 kHz.

| Key | Action |
| --- | --- |
| Space | Start microphone; press again to half-close STT and wait for final results |
| Enter | Synthesize the successful final transcript and play arriving PCM incrementally |
| R | Replay the original microphone recording locally |
| N | Clear the idle take and transcript for a fresh recording |
| Q / Ctrl-C | Stop capture, finish any active stream/playback, then quit |

Capture and playback are mutually exclusive. Capture stops at 60 seconds.
Interim cumulative hypotheses replace the displayed transcript; they do not append.
An incomplete take or buffer overflow is an error, not a successful transcript.
Queues are bounded; slow inference/network can require a fresh take. Playback
inserts silence while waiting for more streamed audio; real-time performance is
not guaranteed. TTS accepts at most 5,000 UTF-8 bytes and 120 seconds of output.
Connect/health deadlines are 10 seconds; speech/playback deadlines are 300 seconds.

Check the same Tonic channel and router gRPC health without opening audio devices:

```sh
cargo run --manifest-path examples/live-speech/Cargo.toml --release -- --check-connection
```

This exits successfully only for router `SERVING`; it does not prove model
readiness or inference. Override the endpoint with `--endpoint URL` on either
command. An explicit `http://` override uses plaintext, suitable only for a
trusted local connection. No credentials are sent.

The fixed selectors are `kyutai-stt-2.6b-en` and `kyutai-tts-1.6b-en-fr`, with
voice `expresso-happy` and language `en-US`. Streaming audio is raw mono PCM16
little-endian at 24 kHz; STT messages stay below 15,360 bytes, and streaming TTS
requests encoding `PCM` (`7`).

**Privacy:** microphone audio and final text leave your machine for the configured
endpoint. Recordings and transcripts remain in bounded process memory, with no
speech payload logging or files. Terminal scrollback and screenshots may retain
what is displayed. Memory is not securely zeroed on release.

**Interruption:** Q waits for clean stream completion rather than cancelling TTS.
Force-quitting, device/network failure, or a deadline during TTS can kill the
backend worker and leave it unready until Kubernetes restarts it. Avoid interrupting
an active synthesis. Fatal terminal failures still restore the terminal and clean
up local tasks/audio, but may cancel the remote call.

**Licenses:** Kyutai models use CC BY 4.0; the selected Expresso Happy voice uses
**CC BY-NC 4.0 (non-commercial use only)**. See the repository's
[TTS artifact licenses](../../services/kyutai-tts/README.md#artifacts-and-licenses)
and [STT provenance](../../services/kyutai-stt/PROVENANCE.md).

Hardware- and network-free checks:

```sh
cargo fmt --manifest-path examples/live-speech/Cargo.toml -- --check
cargo test --manifest-path examples/live-speech/Cargo.toml --locked
cargo clippy --manifest-path examples/live-speech/Cargo.toml --all-targets --locked -- -D warnings
cargo build --manifest-path examples/live-speech/Cargo.toml --locked
```
