"""Exercise the real CLI and SQLite transactions with deterministic M5 responses."""

import contextlib
import json
import os
import sqlite3
import threading
from unittest.mock import patch

import test_asr_cli

import asr_cli as cli
import asr_delivery as delivery
import asr_pipeline as core


class Delivery(test_asr_cli.CommandFixture):
    def setUp(self):
        super().setUp()
        self.db = self.out / ".asr/state.db"
        self.paths = {k: self.out / ("第一讲.1." + k) for k in delivery.ORDER}
        self.enterContext(
            patch(
                "asr_m5.httpx.Client", side_effect=lambda **kw: contextlib.nullcontext()
            )
        )

    def row(self):
        return dict(cli.read_rows(self.db)[0])

    def raw(self):
        return (
            self.db.parent
            / "results"
            / json.loads(self.row()["receipt"])["key"]
            / "response"
        )

    def test_read_single(self):
        self.call()
        source = self.row()["video_path"]
        self.assertEqual(
            delivery.read_single(self.out, source),
            {p.name: p.read_bytes() for p in self.paths.values()},
        )
        with self.assertRaises(ValueError):
            delivery.read_single(self.out, self.db)
        self.paths["json"].write_bytes(b"changed")
        with self.assertRaises(ValueError):
            delivery.read_single(self.out, source)

    def test_repair_pre_partial_mapping_digest(self):
        def mixed(method, url, **kw):
            status, body, kind = self.http(method, url, **kw)
            if method == "GET" and url != "/health":
                task = json.loads(body)
                result = task["result"]
                seg = result["segments"][0]
                result["text"] = seg["text"] = "甲三乙"
                result["words"] = seg["words"] = [
                    {"text": c, "start": 0, "end": 1} for c in "甲3乙"
                ]
                body = json.dumps(task).encode()
            return status, body, kind

        with (
            patch.object(cli.Client, "request", side_effect=mixed),
            patch.object(
                delivery.transcript, "_matches", delivery.transcript._complete_matches
            ),
        ):
            self.call()
        old = self.paths["json"].read_bytes()
        self.assertEqual(json.loads(old)["quality"]["unmapped_word_count"], 3)
        self.paths["json"].unlink()
        self.call("--offline")
        self.assertEqual(self.paths["json"].read_bytes(), old)

    def test_local_only_repair(self):
        self.call()
        expected = self.row()
        body = self.raw().read_bytes()
        self.assertEqual(
            delivery.digest(body), json.loads(expected["receipt"])["sha256"]
        )
        with (
            patch.object(cli, "session", side_effect=AssertionError),
            patch.object(cli, "prepare", side_effect=AssertionError),
        ):
            for path in self.paths.values():
                content = path.read_bytes()
                path.unlink()
                self.call()
                self.assertEqual(path.read_bytes(), content)
                path.write_bytes(b"bad")
                self.call("--offline")
                self.assertEqual(path.read_bytes(), content)
                self.assertEqual(self.row()["transcript_id"], expected["transcript_id"])
        self.assertEqual(self.raw().read_bytes(), body)

    def test_concurrent_reader_during_replacement(self):
        self.call()
        item = self.row()["id"]
        replaced, checked = threading.Event(), threading.Event()
        outcomes = []
        replace = delivery._replace

        def writer(src, dst):
            replace(src, dst)
            if dst == self.paths["json"]:
                replaced.set()
                self.assertTrue(checked.wait(5))

        def reader():
            if replaced.wait(5):
                try:
                    with contextlib.closing(core.StateDB(self.db, readonly=True)) as db:
                        delivery.read_published(db, item, self.paths)
                except ValueError:
                    outcomes.append("blocked")
                finally:
                    checked.set()

        worker = threading.Thread(target=reader)
        worker.start()
        with patch.object(delivery, "_replace", side_effect=writer):
            self.call("--overwrite")
        worker.join(6)
        self.assertEqual(outcomes, ["blocked"])
        with contextlib.closing(core.StateDB(self.db, readonly=True)) as db:
            data = delivery.read_published(db, item, self.paths)
        self.assertEqual(json.loads(data["json"])["id"], self.row()["transcript_id"])

    def test_legacy_writing_completes_original_group_before_conversion(self):
        self.call()
        import asr_m5

        legacy = core.contents(
            self.paths, *asr_m5.validate_result(json.loads(self.raw().read_bytes()))
        )
        hashes = {k: delivery.digest(v) for k, v in legacy.items()}
        with contextlib.closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute(
                """UPDATE media_items SET asr_status='running',asr_phase='writing',
                receipt=NULL,transcript_id=NULL,transcript_version=NULL,asr_task_id='saved',
                digests=?""",
                (json.dumps(hashes),),
            )
        self.paths["srt"].unlink()
        self.calls.clear()
        self.call("--offline", code=2)
        self.assertFalse(self.calls)
        self.call()
        self.assertEqual(self.calls, ["GET"])
        self.assertEqual(self.row()["asr_status"], "done")
        self.assertTrue(core.intact(self.paths, self.row()))
        self.assertIsNone(self.row()["transcript_id"])
        self.assertEqual(self.paths["json"].read_bytes(), legacy["json"])

    def test_bad_complete_retained(self):
        def invalid(method, url, **kwargs):
            status, body, h = self.http(method, url, **kwargs)
            if method == "GET" and url != "/health":
                payload = json.loads(body)
                payload["result"]["words"][0]["start"] = 2
                body = json.dumps(payload).encode()
            return status, body, h

        with patch.object(cli.Client, "request", side_effect=invalid):
            self.call(code=2)
        row = self.row()
        self.assertEqual(row["asr_phase"], "received")
        self.assertTrue(row["transcript_id"])
        self.assertTrue(self.raw().is_file())
        self.call(code=2)
        self.assertEqual(self.calls, ["POST", "GET"])
        self.assertEqual(row["transcript_id"], self.row()["transcript_id"])
        self.assertFalse(any(p.exists() for p in self.paths.values()))

    def test_repair_only_original_endpoint_and_task(self):
        self.call()
        identity = self.row()["transcript_id"]
        self.raw().unlink()
        self.paths["json"].unlink()
        self.calls.clear()
        self.call("--offline", code=2)
        self.call("--url", "http://elsewhere", code=2)
        self.assertFalse(self.calls)
        self.call()
        self.assertEqual(self.calls, ["GET"])
        self.assertEqual(identity, self.row()["transcript_id"])

    def test_registered_corruption_and_no_cache(self):
        with patch.object(delivery, "_convert", side_effect=ValueError("conversion")):
            self.call(code=2)
        row = self.row()
        self.raw().write_bytes(b"corrupt")
        self.call("--offline", code=2)
        self.call()
        self.assertEqual(self.calls, ["POST", "GET", "GET"])
        self.assertEqual(row["transcript_id"], self.row()["transcript_id"])

    def test_rollback_before_rebuild_and_reader_isolation(self):
        self.call()
        old = self.row()
        replace = delivery._replace

        def interrupt(src, dst):
            replace(src, dst)
            if dst == self.paths["json"]:
                raise KeyboardInterrupt

        with patch.object(delivery, "_replace", side_effect=interrupt):
            self.call("--overwrite", code=130)
        item = self.row()
        with (
            contextlib.closing(core.StateDB(self.db)) as db,
            self.assertRaises(ValueError),
        ):
            delivery.read_published(db, item["id"], self.paths)
        self.paths["txt"].unlink()
        (self.raw().parent / "new.txt").unlink()
        with patch.object(delivery, "_convert", side_effect=ValueError("pause")):
            self.call("--offline", code=2)
        self.assertTrue(core.intact(self.paths, old))
        self.call("--offline")
        self.assertEqual(self.row()["transcript_id"], item["transcript_id"])
        self.assertNotEqual(self.row()["transcript_id"], old["transcript_id"])
        self.assertEqual(self.calls.count("POST"), 2)

    def test_delete_lost_then_404_only_for_confirmed_group(self):
        def timed_out(method, url, **kwargs):
            if method == "DELETE":
                raise TimeoutError
            return self.http(method, url, **kwargs)

        with patch.object(cli.Client, "request", side_effect=timed_out):
            self.call()
        self.assertEqual(self.row()["asr_status"], "done")
        self.paths["txt"].unlink()
        with patch.object(
            cli.Client, "request", side_effect=core.AsrHttpError(404, "gone")
        ) as request:
            self.call("-o", str(self.out), source="cleanup", code=2)
            request.assert_not_called()
            self.call("--offline")
            self.call("-o", str(self.out), source="cleanup")
            request.assert_called_once_with(
                "DELETE", "/v1/asr/tasks/saved", timeout=30.0
            )
            self.call("-o", str(self.out), source="cleanup")
            self.assertEqual(request.call_count, 1)

    def test_unregistered_and_hardlink_rejected(self):
        self.call()
        raw = self.raw()
        other = self.root / "other"
        other.write_bytes(raw.read_bytes())
        raw.unlink()
        os.link(other, raw)
        self.paths["json"].unlink()
        self.call("--offline", code=2)
        self.assertFalse(self.paths["json"].exists())
        self.assertTrue(other.exists())

    def test_migrate_without_task_id_and_legacy_writing(self):
        self.call()
        payload = json.loads(self.raw().read_bytes())
        del payload["task_id"]
        self.paths["json"].write_bytes(json.dumps(payload).encode())
        hashes = {k: delivery.digest(p.read_bytes()) for k, p in self.paths.items()}
        with contextlib.closing(sqlite3.connect(self.db)) as con, con:
            con.execute(
                """UPDATE media_items SET receipt=NULL,transcript_version=NULL,
                transcript_id=NULL,asr_phase='writing',asr_status='running',digests=?""",
                (json.dumps(hashes),),
            )
        before = delivery.digest(self.db.read_bytes())
        dest = self.root / "new"
        args = ["migrate", str(self.db), "-o", str(dest)]
        with patch.object(cli, "session", side_effect=AssertionError):
            self.assertEqual(cli.main(args + ["--dry-run"]), 0)
            self.assertFalse(dest.exists())
            self.assertEqual(cli.main(args), 0)
            output = dest / self.paths["json"].name
            doc = json.loads(output.read_bytes())
            self.assertTrue(doc["id"])
            self.assertEqual(cli.main(args), 0)
            self.assertEqual(doc, json.loads(output.read_bytes()))
            self.assertEqual(before, delivery.digest(self.db.read_bytes()))
            self.paths["txt"].write_bytes(b"bad")
            self.assertEqual(cli.main(args), 2)
            self.assertEqual(doc, json.loads(output.read_bytes()))
