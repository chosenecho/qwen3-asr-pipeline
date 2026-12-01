# AGENTS.md — qwen3-asr-pipeline

Python >= 3.12 (stdlib only + `ffmpeg`/`ffprobe`) + Node >= 22.13 (contract test).

## Key Invariants
1. **Shared output layout**: `asr_pipeline.py` and `.pi/extensions/qwen-asr.ts` write `<stem>.txt`, `<stem>.srt`, and optional `<stem>.json` atomically via `.tmp` rename, with no `.complete.json` lock file between clients.
2. **Modal sync routing**: Modal deployments run `ENABLE_ASYNC_TASKS=false`. Both `asr_pipeline.py` (`_is_modal_url` / `Modal-Key`) and `.pi/extensions/qwen-asr.ts` route `mode="auto"` on Modal to `POST /v1/asr/transcribe`, and fall back on 503 `ASYNC_TASKS_DISABLED`.
3. **Single subtitle generation**: Async polling builds `.srt` locally from returned `segments` without a redundant `/subtitle` HTTP fetch.

## Verification
```bash
python -m unittest discover -s tests -v
node --test tests/test_pi_contract.mjs
```
