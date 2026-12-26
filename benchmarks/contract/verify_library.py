"""Read-only v1/v2 release check for a completed isolated test library.

Use an installed wheel, jsonschema and python -I. Keep the output report private.
"""

import argparse
import json
from contextlib import closing
from pathlib import Path
from time import perf_counter

from jsonschema import Draft202012Validator, FormatChecker

import asr_delivery as delivery
import asr_media
import asr_pipeline as core
import asr_transcript as transcript


def check(root, verify_source):
    validators = {
        v: Draft202012Validator(
            transcript.parse(transcript.schema_path(v).read_bytes()),
            format_checker=FormatChecker(),
        )
        for v in (transcript.VERSION, transcript.PARTIAL_VERSION)
    }
    results = []
    with closing(core.StateDB(root / ".asr/state.db", readonly=True)) as db:
        if db.conn.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise ValueError("SQLite integrity check failed")
        for item in db.all_items():
            row = dict(item)
            paths = db.paths(row, root.parent, True)
            group = delivery.read_published(db, row["id"], paths)
            doc = transcript.parse(group["json"])
            validators[doc["schema_version"]].validate(doc)
            transcript.validate(doc)
            if (
                row["transcript_id"] != doc["id"]
                or row["transcript_version"] != doc["schema_version"]
            ):
                raise ValueError("Document ID or version mismatch")
            receipt = transcript.parse(row["receipt"])
            bound = dict(row, asr_task_id=receipt["binding"]["asr_task_id"])
            info, directory = delivery._receipt(db, bound, None)
            raw = delivery._read(directory / "response", info["sha256"])
            start = perf_counter()
            rebuilt, notes, summary = delivery._convert(bound, raw)
            if receipt.get("summary", summary) != summary:
                raise ValueError("Wrong alignment summary")
            elapsed = perf_counter() - start
            if group != rebuilt:
                raise ValueError(
                    "Offline rebuild did not reproduce the committed bytes"
                )
            if verify_source:
                delivery.check_source(row)
                if (
                    asr_media.digest(Path(row["video_path"]), row["source_version"])
                    != doc["source"]["sha256"]
                ):
                    raise ValueError("Source SHA-256 mismatch")
            results.append(
                {
                    "file": row["video_rel_path"],
                    "id": doc["id"],
                    "task": bound["asr_task_id"],
                    "source": doc["source"]["sha256"],
                    "upload": row["audio_sha256"],
                    "raw": info["sha256"],
                    "raw_bytes": len(raw),
                    "output": transcript.parse(row["digests"]),
                    "bytes": sum(map(len, group.values())),
                    "segments": len(doc["segments"]),
                    "language": doc["recognition"]["language"],
                    "words": len(doc["words"]),
                    "quality": doc["quality"],
                    "offline_seconds": elapsed,
                    "notes": notes,
                    **summary,
                }
            )
    if not results:
        raise ValueError("Empty test library")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--verify-source", action="store_true")
    args = parser.parse_args()
    print(
        json.dumps(
            check(args.root.resolve(strict=True), args.verify_source),
            ensure_ascii=True,
            indent=2,
        )
    )
