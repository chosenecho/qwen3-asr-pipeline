import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from asr_m5 import Client
from asr_pipeline import AsrProtocolError


class ChunkUpload(unittest.TestCase):
    def test_order_identity_and_integrity(self):
        data = b"a" * 1048576 + b"b" * 1048576 + b"a" * 1048576 + b"end"
        parts = {}
        client = Client.__new__(Client)
        client.args = Mock(poll_retries=0)
        client.allow_partial_alignment = False
        client.chunk_upload = True

        def request(method, route, **kwargs):
            if method == "PUT":
                digest = route.split("/")[-1]
                self.assertEqual(digest, hashlib.sha256(kwargs["content"]).hexdigest())
                parts[digest] = kwargs["content"]
                return
            self.assertEqual(method, "POST")
            self.assertEqual(b"".join(parts[k] for k in kwargs["json"]), data)
            self.assertEqual(
                kwargs["params"],
                {"sha256": hashlib.sha256(data).hexdigest(), "suffix": ".m4a"},
            )
            return 200, b'{"task_id":"wrong"}', "application/json"

        client.request = request
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "sample.m4a"
            path.write_bytes(data)
            with self.assertRaises(AsrProtocolError):
                client.submit(path)
