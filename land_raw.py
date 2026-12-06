"""Land an immutable copy of a scenario delivery file under its SHA-256."""
import argparse
import hashlib
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def land(source: Path, root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as incoming, NamedTemporaryFile(dir=root, delete=False) as output:
        staging = Path(output.name)
        try:
            digest = hashlib.sha256()
            for chunk in iter(lambda: incoming.read(1024 * 1024), b""):
                output.write(chunk)
                digest.update(chunk)
            output.flush()
            os.fsync(output.fileno())
            target = root / (digest.hexdigest() + ".jsonl")
            try:
                os.link(staging, target)
            except FileExistsError:
                with target.open("rb") as existing:
                    if hashlib.file_digest(existing, "sha256").digest() != digest.digest():
                        raise ValueError("Existing raw file failed checksum verification")
            return target
        finally:
            staging.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(land(args.source, args.root))
