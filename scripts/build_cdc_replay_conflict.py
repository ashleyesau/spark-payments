import gzip
import hashlib
import json
from pathlib import Path

root = Path("data/cdc/phase07/batches")
original = root / "batch-002"
target = root / "batch-002-conflict"

manifest = json.loads(
    (original / "manifest.json").read_text()
)

source_bytes = (original / "source-effects.ndjson").read_bytes()
decoded_bytes = (original / "decoded.ndjson.gz").read_bytes()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


assert sha256(source_bytes) == manifest["source_sha256"]
assert sha256(decoded_bytes) == manifest["decoded_sha256"]

source = [
    json.loads(line)
    for line in source_bytes.splitlines()
]

decoded = [
    json.loads(line)
    for line in gzip.decompress(decoded_bytes).splitlines()
]

source_matches = [
    row for row in source
    if row["table_name"] == "merchant_transactions"
    and row["business_key"]["transaction_id"] == "P002"
]

decoded_matches = [
    row for row in decoded
    if row["source"]["table"] == "merchant_transactions"
    and row["after"]["transaction_id"] == "P002"
]

assert len(source_matches) == len(decoded_matches) == 1

assert source_matches[0]["after_image"]["amount_minor"] == 34000
assert decoded_matches[0]["after"]["amount_minor"] == 34000

source_matches[0]["after_image"]["amount_minor"] = 34001
decoded_matches[0]["after"]["amount_minor"] = 34001

assert len(source) == len(decoded) == manifest["expected_count"]


def encode(rows):
    return "".join(
        json.dumps(row, sort_keys=True) + "\n"
        for row in rows
    ).encode("utf-8")


source_bytes = encode(source)
decoded_bytes = gzip.compress(encode(decoded), mtime=0)

manifest["source_sha256"] = sha256(source_bytes)
manifest["decoded_sha256"] = sha256(decoded_bytes)

target.mkdir(exist_ok=False)

(target / "source-effects.ndjson").write_bytes(source_bytes)
(target / "decoded.ndjson.gz").write_bytes(decoded_bytes)
(target / "manifest.json").write_text(
    json.dumps(manifest, indent=2) + "\n"
)

print("Events:", len(decoded))
print("P002 amount: 34000 -> 34001")
print("Batch ID:", manifest["batch_id"])
print("Conflict fixture:", target)
