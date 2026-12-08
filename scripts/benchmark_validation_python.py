import hashlib
import json
import os
import sys
import time

from dataclasses import asdict
from pathlib import Path

from bronze.index import build_index
from bronze.landing import LandingReader

scope = sys.argv[1]

assert scope in {"full", "base", "increment"}

root = Path(os.environ.get(
    "BRONZE_BENCH_ROOT",
    "data/cdc/phase07/bench-100k",
))

manifest = json.loads((root / "manifest.json").read_text())

selected = [
    item for item in manifest["files"]
    if scope == "full" or item["path"].startswith(f"{scope}/")
]


class ManifestSource:
    def __init__(self, entries):
        self.paths = {
            item["path"].split("/", 1)[1]: root / item["path"]
            for item in entries
        }

        assert len(self.paths) == len(entries)

    def list_keys(self, prefix):
        return sorted(
            key for key in self.paths
            if key.startswith(prefix)
        )

    def read(self, key):
        return self.paths[key].read_bytes()


reader = LandingReader(ManifestSource(selected), "cdc/cdc_r01/")
expected = sum(item["rows"] for item in selected)

start = time.perf_counter()
cpu_start = time.process_time()

index = build_index(reader, workers=2, source_db=manifest["source_db"])
index.require_complete()
summary = index.summary()

elapsed = time.perf_counter() - start
cpu = time.process_time() - cpu_start

assert summary.events_read == expected
assert summary.unique_events == expected
assert summary.duplicates == 0
assert summary.incomplete == 0

identity = hashlib.sha256()
content = hashlib.sha256()

for table in sorted(summary.by_table):
    for lsn, position in index.keys(table):
        holder = index.object_of((lsn, position)).key

        key = f"{table}\t{lsn}\t{position}\t{holder}"

        identity.update((key + "\n").encode("ascii"))

        value = index._transactions[lsn].hashes[position]

        content.update(
            f"{key}\t{value:016x}\n".encode("ascii")
        )

print(json.dumps(asdict(summary), indent=2))
print(f"Scope: {scope}")
print(f"Elapsed seconds: {elapsed:.3f}")
print(f"CPU seconds: {cpu:.3f}")
print(f"Rows/sec: {expected / elapsed:.2f}")
print(f"Input bytes: {sum(item['bytes'] for item in selected)}")
print(f"Identity digest: {identity.hexdigest()}")
print(f"Content digest: {content.hexdigest()}")
print("PYTHON VALIDATION VERIFIED")
