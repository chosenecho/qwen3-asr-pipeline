# qwen3-asr-pipeline

Python v2 extracts audio with ffmpeg and transcribes it via a Qwen3 ASR HTTP endpoint. The runtime requires Python 3.12+ and ffmpeg/ffprobe on PATH. The Pi extension in `.pi/extensions/qwen-asr.ts` runs independently.

## Start a new library

Copy `.env.example` to `.env` and configure a local server or Modal endpoint. Existing environment variables win. The following PowerShell example assumes a running local ASR server.

```powershell
Copy-Item .env.example .env
python asr_pipeline.py endpoints --endpoint local --check
python asr_pipeline.py extract "D:\Videos" --group course1 --workers 4
python asr_pipeline.py transcribe --group course1 --endpoint local --concurrency 4 --save-json
python asr_pipeline.py status --group course1
python asr_pipeline.py list --group course1 --asr-status failed --json
```

The first extract initializes `data/pipeline-v2.db`. Use `--db PATH` **before** the command for a separate library. Audio goes to `data/audio-v2`, transcripts to `data/transcripts-v2`. Keep each library's roots separate. Use the same group and directory root for subsequent scans. A single file is relative to its parent directory.

| Command | Behavior in v2 |
| --- | --- |
| extract | Scan supported videos recursively, register the batch, then extract MP3, Opus, WAV or M4A (`--preset copy` with AAC fallback). Repeating a scan skips matching source and audio stamps. |
| transcribe | Select by group or comma-separated `--ids`. Use `--limit`, `--language`, `--include-words`, `--save-json`, `--no-retry-failed` or `--keep-remote-task` as needed. |
| endpoints | Show named endpoint URLs and word settings. `--check` performs authenticated GET /health. Use `ASR_<NAME>_BASE_URL`, `_API_KEY`, `_HEADERS` (JSON object) and `_INCLUDE_WORDS`. Explicit URL overrides do not inherit unrelated credentials. |
| status / list | Return grouped counts and errors or individual rows. `--json` selects compact JSON. Inspect paths and task IDs locally before sharing output. |
| reconcile | Preview repairs. Add `--apply` to invalidate stale audio or transcripts and finish interrupted writes whose checksums match. Pass the original `--output-dir` if customized. |
| reset | Reset the selected stage and statuses in SQLite. Files remain on disk. Resetting audio also invalidates ASR. |

## Routing and recovery

- Auto mode uses synchronous transcription for Modal URLs or Modal authentication headers. For other endpoints, recordings longer than 150 seconds use asynchronous tasks by default. A 503 with `ASYNC_TASKS_DISABLED` during submission falls back to synchronous transcription, including when prefetch is on.
- `--prefetch N` permits up to N extra workers to prepare or submit requests beyond the active polling/sync limit. `--watch` follows the current extraction batch and rechecks after draining. Start it after registration. Extraction marks the selected batch pending before workers start, including overwrites. Skipped matching files do not count toward the extraction limit. Watch rechecks changed audio versions and skips failed extractions. A hard crash can leave unfinished audio waiting. Resume extraction or interrupt watch with Ctrl+C.
- If changed inputs would invalidate an active or uncertain request, `reconcile` reports a conflict and returns 2. `--apply` preserves the request and repairs other safe rows. Verify the remote outcome before resetting or overwriting.
- To resume a paused task, repeat the original transcribe command with the same endpoint and options. A saved task ID is polled directly. A local timeout or missing remote task keeps that identity. An unknown submission outcome requires manual verification at the server before using `--overwrite` or resetting. Either can duplicate work.
- Each stage allows one Python writer per database. OS locks release on process exit. Empty `.lock` files beside the database can remain. Use one database per output tree. Pi and other databases do not participate in these locks.
- Output files are `<stem>.txt`, `<stem>.srt` and optionally `<stem>.json` under the group and relative folder. Async subtitles come from returned segments. Each file is replaced atomically. A crash can leave a mixed set. The database stores SHA-256 digests before replacement and validates them before recovering. No completion marker is created.
- A complete, untracked set such as Pi output is left untouched without claiming its provenance. Partial untracked sets require review before explicit overwrite. Keep the original output root for tracked rows. To get missing raw JSON after a successful text-only run, use `--save-json --overwrite`. Once a row tracks JSON, overwrites refresh it alongside TXT and SRT even when you omit `--save-json`.
- SQLite uses WAL with synchronous NORMAL. Process interruptions are recoverable. Power failure can roll back recent commits. Source and audio stamps use file size and modification time. Use explicit overwrite after replacing content while preserving both.

```powershell
python asr_pipeline.py reconcile --group course1
python asr_pipeline.py reconcile --group course1 --apply
python asr_pipeline.py reset --group course1 --stage asr --status failed
```

## Breaking changes

Start with a fresh database. There is no legacy upgrade, adoption, old task resumption or run history table. Unknown schemas are rejected. The old `data/pipeline.db`, `data/audio` and `data/transcripts` are not default targets. CLI output, state fields, configuration parsing and status codes changed. The old progress frequency and legacy adoption flags are removed. Batch failure or interruption returns 2. Configuration errors return nonzero.

The unchanged Release tool still reads `data/pipeline.db` and `data/transcripts`. Running it may package **old** content. It will not discover the v2 library. Its public snapshots are not executable v2 databases. Do not rename a v2 database to replace a legacy library. Preserve the old library separately.

## Verification

Use Node 22.13+ for Pi contracts. Hypothesis is a development dependency only.

```powershell
uv sync --frozen --dev
.\.venv\Scripts\Activate.ps1
python -m unittest discover -s tests -v
node --test tests/test_pi_contract.mjs
python benchmarks/history.py
```

See the [current development plan](DEVELOPMENT_PLAN.md) for upcoming work. The [archived v2 plan](docs/DEVELOPMENT_PLAN_v2.md), [defect register](docs/defects.md) and [performance report](docs/results.md) document the v2 workloads, evidence and limitations.
