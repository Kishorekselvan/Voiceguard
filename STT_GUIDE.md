# VoiceGuard Speech-to-Text (STT) Guide

VoiceGuard includes an optional local Speech-to-Text service powered by **`faster-whisper`** (`CPU` + `int8` by default, no GPU required). Direct transcript ingestion (`POST /api/v1/events`) remains unchanged.

## 1. Configuration

Environment variables (`.env.example`):

```dotenv
STT_ENABLED=true
STT_PROVIDER=faster-whisper
STT_MODEL=base
STT_DEVICE=cpu
STT_COMPUTE_TYPE=int8
```

- **Supported Formats**: `.wav`, `.mp3`, `.m4a`, `.ogg`, `.flac` (decoded via `ffmpeg` / `av`).
- **Limits**: `25 MB` max upload (`stt_max_file_bytes`), `600s` max duration (`stt_max_duration_seconds`), `60s` timeout (`stt_timeout_seconds`).
- **Temp Storage**: Uploaded audio bytes are written to a temporary file, transcribed, and deleted in a `finally` block (never stored permanently).
- **Speaker Attribution**: Without diarization, segment `speaker` defaults explicitly to `"unknown"`.

## 2. API Endpoint: `POST /api/v1/transcribe`

Protected by `API_INGEST_TOKEN`. By default (`submit_to_audit=false`), it only returns the timestamped transcript and does **not** create an audit event. Set `submit_to_audit=true` to forward the transcript through `ingest_transcript_event`.

```bash
curl -X POST http://127.0.0.1:8000/api/v1/transcribe \
  -H "Authorization: Bearer dev-ingest-token" \
  -F "file=@sample.wav" \
  -F "submit_to_audit=false"
```

Example response:

```json
{
  "transcript": "Please provide your verification code.",
  "segments": [
    {
      "start": 0.0,
      "end": 2.4,
      "text": "Please provide your verification code.",
      "speaker": "unknown"
    }
  ],
  "language": "en",
  "model": "base",
  "status": "completed",
  "duration_seconds": 2.4,
  "error": null,
  "submitted_to_audit": false,
  "ingestion": null
}
```

## 3. CPU Limitations

CPU `int8` inference with `base` or `tiny` is suitable for offline evaluation and low-concurrency uploads; high-throughput live audio streams require GPU acceleration or a dedicated STT worker pool.
