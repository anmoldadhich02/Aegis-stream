import hashlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from land_raw import land


class RawLandingTest(TestCase):
    def test_concurrent_replay_and_integrity(self):
        with TemporaryDirectory() as tmp:
            source = Path(tmp) / "input"
            root = Path(tmp) / "raw"
            data = b'{"amount":2}\r\n{\xff\n'
            source.write_bytes(data)
            with ThreadPoolExecutor(4) as pool:
                paths = list(pool.map(lambda _: land(source, root), range(8)))
            target = root / (hashlib.sha256(data).hexdigest() + ".jsonl")
            self.assertEqual(paths, [target] * 8)
            self.assertEqual(target.read_bytes(), data)
            self.assertEqual(list(root.iterdir()), [target])
            target.write_bytes(b"damaged")
            with self.assertRaisesRegex(ValueError, "checksum"):
                land(source, root)
            self.assertEqual(target.read_bytes(), b"damaged")
