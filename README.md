# qwen3-asr-pipeline

Client pipeline for extracting audio from local videos (ffmpeg) and batch-transcribing via `qwen3-asr-server` (or Modal serverless endpoint), writing `.txt`, `.srt`, and optional `.json` files alongside SQLite progress tracking in `data/pipeline.db`. Also includes a Pi agent extension (`.pi/extensions/qwen-asr.ts`).

## Structure
- `asr_pipeline.py` — Zero-dependency Python CLI (`extract`, `transcribe`, `reconcile`, `status`, `list`, `reset`, `endpoints`).
- `.pi/extensions/qwen-asr.ts` — Pi extension tool & `/qwen-asr` command sharing the same output layout and Modal sync routing.
- `scripts/release_artifacts.py` — Package, verify (SHA-256 + PAX `.tar.gz`), and restore transcript bundles & sanitized DB snapshots for GitHub Releases.

## Quick Start

```bash
cp .env.example .env

# 1. Extract 16kHz mono MP3 audio from videos into SQLite state
python asr_pipeline.py extract /path/to/videos --group course1

# 2. Batch transcribe (auto-selects sync for Modal or async for long recordings on local GPU)
python asr_pipeline.py transcribe --group course1 --endpoint local
```

## Notes
- Modal endpoints (`*.modal.run` or `Modal-Key` / `Modal-Secret` headers) auto-route to `POST /v1/asr/transcribe` (matching `ENABLE_ASYNC_TASKS=false` on serverless containers). If a server returns HTTP 503 `ASYNC_TASKS_DISABLED`, both CLI and Pi extension fall back to sync automatically.
- Outputs are written directly as `<stem>.txt`, `<stem>.srt`, and optional `<stem>.json`; both clients treat existing `.txt` + `.srt` files as completed unless `--overwrite` is passed.

## Tests

```bash
python -m unittest discover -s tests -v
node --test tests/test_pi_contract.mjs
```
