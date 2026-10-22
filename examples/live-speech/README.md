# Live speech demo

A standalone Ratatui client for microphone → streaming STT → single-voice TTS.
It uses native Google gRPC through `https://whispers.holdenitdown.net:443`, with normal system TLS trust.
The client downloads no models and changes no server configuration.

From the repository root, with Rust 1.96:

```sh
cargo run --manifest-path examples/live-speech/Cargo.toml --release
```

On macOS, allow microphone access for your terminal in System Settings → Privacy & Security → Microphone.
On Linux, install ALSA development headers and pkg-config (Debian/Ubuntu: `sudo apt install libasound2-dev pkg-config`).
Use an interactive terminal and default input/output devices.
The default device configuration must use f32, i16, or u16 samples, 1–8 channels, and an 8–192 kHz sample rate.
Unsupported configurations fail explicitly.
Audio uses mono PCM16 little-endian at 24 kHz after a stateful resample.

## Controls

| Key | Action |
| --- | --- |
| Space | Start microphone; press again to half-close STT and wait for final results |
| Enter | Synthesize the successful final transcript through the single voice |
| R | Replay the original microphone audio locally |
| N | Cancel active work, delete the previous take, and start fresh |
| Q / Ctrl-C | Cancel upload, finalization, or playback immediately; delete local audio and quit |
| Up / Down, Page Up / Page Down, Home | Scroll the transcript or return to its start |

Capture and playback are mutually exclusive.
The plain mode defaults to 60 seconds; `--duration SECONDS` accepts 1–60 seconds.
Plain STT and playback retain the 300-second deadline.
Live provisional cumulative text replaces the previous hypothesis.
Only a server final response enables TTS.
An incomplete take, missing final response, or buffer overflow produces an explicit error.

## Opt-in diarization and four-hour takes

Diarization requires the backend's optional Community-1 variant and explicit operator configuration for long audio and finalization limits.
The ordinary backend configuration does not enable this feature.
The selected endpoint must route the opt-in request to that backend.
This client does not enable, download, or configure the model.
GPU capacity, four-hour throughput, and deployed runtime readiness remain unverified.

Choose an existing persistent disk directory outside this source repository:

```sh
mkdir -p "$HOME/whispers-scratch"
cargo run --manifest-path examples/live-speech/Cargo.toml --release -- \
  --diarization --scratch-dir "$HOME/whispers-scratch" --duration 14400
```

- `--diarization` requires an explicit `--scratch-dir DIR`; no implicit temporary directory exists.
- Its default duration is 14,400 seconds; `--duration` accepts 1–14,400 seconds.
- The scratch directory must reside on disk, not a RAM disk or volatile filesystem.
- The client rejects the source repository, `/tmp`, `/private/tmp`, `/dev/shm`, and `/run` paths.
- On Linux, the client also rejects tmpfs and ramfs filesystem types.
- The request enables only an empty `RecognitionFeatures.diarization_config`; it requests no word offsets.
- The explicit gRPC timeout and outer deadline allow eight hours: four hours of capture plus four hours of finalization.
- After Space stops the microphone, the UI retains the request and displays that finalization remains pending.
- Disabled models, resource limits, deadlines, worker failures, and invalid final responses produce explicit errors.
- Q, Ctrl-C, and N cancel the request instead of half-close-and-wait.

All text before the server final remains provisional.
A final response with speech must contain cumulative transcript words and speaker labels.
An empty or whitespace-only final transcript with no words represents successful silence.
The UI groups consecutive words with the same label into speaker turns; an empty label appears as `unknown`.
Speaker labels must contain at most 256 UTF-8 bytes and no control characters; unsafe labels fail validation.
Labels apply only to this take, not to real identities or speakers across takes.
Attribution approximates message boundaries; it does not provide precise word alignment, timestamps, or a precise speaker timeline.
The client displays no final turns without a valid server final response.
The diarized path caps transcript text and rendered speaker turns at 1 MiB each, with a 4 MiB response decode limit.
Plain mode retains its 64 KiB transcript and 128 KiB decode limits.

## Storage, bounds, and cancellation

Plain mode retains only its short take in bounded process memory.
Diarized mode never retains or clones the complete PCM recording in memory.
Each take owns a private directory (0700) and PCM file (0600) beneath the explicit scratch directory.
The file quota equals `duration × 24,000 × 2` bytes: at most 691,200,000 bytes for four hours.
Capture also limits the sample count at the actual hardware rate.
The input callback writes only to a two-second ring; it performs no disk operations.
An asynchronous consumer writes bounded chunks to disk before upload.
Each upload queue holds at most 16 chunks of 3,840 bytes.
Disk errors, quota excess, or full queues stop the take visibly; the client never silently drops audio.

A successful take remains available only for local replay until N, Q, Ctrl-C, or process exit.
Replay reads the file incrementally through a bounded two-second output ring; it does not read the whole file into memory.
Cancellation aborts the local request task, closes audio devices, discards transcript updates, and unlinks the owned file and directory.
A new take cannot receive late results from a cancelled task.
Ordinary failure and object destruction also remove the file.
Abrupt process termination or power loss can leave scratch files; remove stale private take directories manually.
Deletion does not securely erase storage blocks, memory, filesystem snapshots, or backups.

TTS remains single-voice, with at most 5,000 UTF-8 text bytes and 120 seconds of output.
It does not synthesize separate speaker voices.
Playback inserts silence while it awaits audio; the client guarantees no real-time throughput.
Cancellation during TTS can stop a backend worker and require backend recovery.
Connect and health deadlines remain 10 seconds.

## Endpoint and privacy

Check router health without audio hardware or model inference:

```sh
cargo run --manifest-path examples/live-speech/Cargo.toml --release -- --check-connection
```

Success proves only router `SERVING`, not model readiness.
Override the endpoint with `--endpoint URL` on either command.
An explicit `http://` override uses plaintext; use it only for a trusted local connection.
The client sends no credentials.

The fixed selectors are `kyutai-stt-2.6b-en` and `kyutai-tts-1.6b-en-fr`, with voice `expresso-happy` and language `en-US`.
STT messages stay below 15,360 bytes; streaming TTS requests encoding `PCM` (`7`).

**Privacy:** microphone audio and final text leave your machine for the selected endpoint.
The client logs no speech payloads.
Diarized mode stores private local audio on the explicit disk path as described above.
Terminal scrollback and screenshots can retain displayed text.

**Licenses:** Kyutai models use CC BY 4.0; the selected Expresso Happy voice uses **CC BY-NC 4.0 (non-commercial use only)**.
See the repository's [TTS artifact licenses](../../services/kyutai-tts/README.md#artifacts-and-licenses)
and [STT provenance](../../services/kyutai-stt/PROVENANCE.md).
The backend operator must also satisfy the Community-1 artifact and access requirements.

## Local checks

These checks use fake streams and files, not microphones, model downloads, or inference:

```sh
cargo fmt --manifest-path examples/live-speech/Cargo.toml -- --check
cargo test --manifest-path examples/live-speech/Cargo.toml --locked
cargo clippy --manifest-path examples/live-speech/Cargo.toml --all-targets --locked -- -D warnings
cargo build --manifest-path examples/live-speech/Cargo.toml --locked
```
