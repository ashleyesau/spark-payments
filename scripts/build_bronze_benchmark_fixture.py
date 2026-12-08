import argparse
import gzip
import hashlib
import json
import shutil
from collections import Counter
from pathlib import Path

from tests.bronze_synth import LazyLanding, PREFIX, SOURCE_DB

parser = argparse.ArgumentParser()
parser.add_argument("--transactions", type=int, default=50)
parser.add_argument("--base-transactions", type=int, default=40)
parser.add_argument("--output", default="data/cdc/phase07/bench-100k")

args = parser.parse_args()

assert 0 < args.base_transactions < args.transactions

root = Path(args.output)
gib = 1024 ** 3

assert shutil.disk_usage(root.parent).free >= 11 * gib

landing = LazyLanding(
    transactions=args.transactions,
    tx_size=2000,
    merchants=50,
)

cutoff = landing.commit_lsn(args.base_transactions)

root.mkdir(parents=True, exist_ok=False)

counts = Counter()
files = []

for key in landing.list_keys(PREFIX):
    filename = key.rsplit("/", 1)[-1]
    lsn = int(filename.split("_")[1], 16)

    batch = "base" if lsn < cutoff else "increment"

    payload = landing.read(key)
    rows = len(gzip.decompress(payload).splitlines())

    assert shutil.disk_usage(root).free >= 10.25 * gib

    path = root / batch / key
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("xb") as file:
        file.write(payload)

    counts[batch] += rows

    files.append({
        "path": str(path.relative_to(root)),
        "rows": rows,
        "bytes": len(payload),
        "sha256": hashlib.sha256(payload).hexdigest(),
    })

assert counts["base"] == args.base_transactions * 2000
assert sum(counts.values()) == args.transactions * 2000
assert len(files) == args.transactions * 2

manifest = {
    "source_db": SOURCE_DB,
    "counts": dict(counts),
    "files": files,
}

(root / "manifest.json").write_text(
    json.dumps(manifest, indent=2) + "\n"
)

print("Base events:", counts["base"])
print("Increment events:", counts["increment"])
print("Total events:", sum(counts.values()))
print("Files:", len(files))
print("Compressed bytes:", sum(f["bytes"] for f in files))
print("BENCHMARK FIXTURE VERIFIED")
