import copy
import gzip
import hashlib
import json
import sys

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bronze.events import event_hash
from bronze.index import build_index
from bronze.landing import LandingReader
from cdc.dedup import events_in


source = Path("data/cdc/phase07/landing")
output = Path(sys.argv[1])

originals = {}

for path in sorted(source.rglob("*.ndjson.gz")):
    key = "cdc/cdc_r01/" + "/".join(path.parts[-3:])
    payload = path.read_bytes()

    originals[key] = (payload, events_in(payload))

assert len(originals) == 5
assert sum(len(rows) for _, rows in originals.values()) == 7

source_db = next(
    event["source"]["db"]
    for _, rows in originals.values()
    for event in rows
)

base = {
    key: (payload, len(rows))
    for key, (payload, rows) in originals.items()
}

payment_key, target_index = next(
    (key, i)
    for key, (_, rows) in originals.items()
    for i, event in enumerate(rows)
    if event["source"]["table"] == "merchant_transactions"
    and event["transaction"]["size"] > 1
)

payment_payload, payment_rows = originals[payment_key]
target = payment_rows[target_index]

parent, filename = payment_key.rsplit("/", 1)

first, last = [
    int(value, 16)
    for value in filename.removeprefix("lsn_")
    .removesuffix(".ndjson.gz").split("_")
]

assert first > 0

duplicate_key = (
    f"{parent}/lsn_{first - 1:016x}_{last:016x}.ndjson.gz"
)

assert duplicate_key not in base
assert duplicate_key < payment_key


def encode(rows):
    raw = "".join(
        json.dumps(row, separators=(",", ":"), ensure_ascii=True)
        + "\n"
        for row in rows
    ).encode("ascii")

    return gzip.compress(raw, mtime=0), len(rows)


def mutate(change):
    rows = copy.deepcopy(payment_rows)
    change(rows[target_index])

    objects = dict(base)
    objects[payment_key] = encode(rows)

    return objects


def replace_payload(payload):
    objects = dict(base)
    objects[payment_key] = (payload, len(payment_rows))

    return objects


cases = {"clean": (base, "PASS")}

# Matching replay, with changed ingestion clocks.
duplicate = copy.deepcopy(target)

duplicate["ts_ms"] += 1

duplicate["ingested_at"] = (
    datetime(1970, 1, 1, tzinfo=timezone.utc)
    + timedelta(milliseconds=duplicate["ts_ms"])
).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

assert event_hash(duplicate) == event_hash(target)

objects = dict(base)
objects[duplicate_key] = encode([duplicate])

cases["equal_duplicate"] = (objects, "PASS")

# Conflicting replay.
conflict = copy.deepcopy(duplicate)
conflict["after"]["amount_minor"] += 1

assert event_hash(conflict) != event_hash(target)

objects = dict(base)
objects[duplicate_key] = encode([conflict])

cases["conflicting_duplicate"] = (
    objects, "DisagreementError"
)

# Missing transaction position.
remaining = [
    row for i, row in enumerate(payment_rows)
    if i != target_index
]

objects = dict(base)

if remaining:
    objects[payment_key] = encode(remaining)
else:
    objects.pop(payment_key)

cases["missing_position"] = (
    objects, "IncompleteTransactions"
)


def change_size(event):
    event["transaction"]["size"] += 1


def change_order(event):
    event["after"] = dict(
        reversed(list(event["after"].items()))
    )


def change_type(event):
    event["after"]["amount_minor"] = str(
        event["after"]["amount_minor"]
    )


def change_lsn(event):
    event["source"]["commit_lsn"] = last + 1


def change_structure(event):
    del event["flags"]


cases["inconsistent_size"] = (
    mutate(change_size), "IncompleteTransactions"
)

cases["wrong_column_order"] = (
    mutate(change_order), "EventError"
)

cases["invalid_type"] = (
    mutate(change_type), "MappingError"
)

cases["outside_lsn_range"] = (
    mutate(change_lsn), "EventError"
)

cases["invalid_structure"] = (
    mutate(change_structure), "EventError"
)

raw = gzip.decompress(payment_payload)

# Valid concatenated gzip with zero padding.
mid = len(raw) // 2

concatenated = (
    gzip.compress(raw[:mid], mtime=0)
    + b"\x00\x00"
    + gzip.compress(raw[mid:], mtime=0)
    + b"\x00"
)

assert gzip.decompress(concatenated) == raw

cases["concatenated_gzip"] = (
    replace_payload(concatenated), "PASS"
)

# Invalid object framing.
cases["missing_line_feed"] = (
    replace_payload(gzip.compress(raw[:-1], mtime=0)),
    "EventError",
)

cases["trailing_gzip_garbage"] = (
    replace_payload(payment_payload + b"not-gzip"),
    "EventError",
)

lines = raw[:-1].split(b"\n")
lines[0] += b" {}"

cases["trailing_json"] = (
    replace_payload(
        gzip.compress(b"\n".join(lines) + b"\n", mtime=0)
    ),
    "EventError",
)


class ManifestSource:
    def __init__(self, root, entries):
        self.paths = {
            item["path"].split("/", 1)[1]:
                root / item["path"]
            for item in entries
        }

    def list_keys(self, prefix):
        return sorted(
            key for key in self.paths
            if key.startswith(prefix)
        )

    def read(self, key):
        return self.paths[key].read_bytes()


def digests(index, summary):
    identity = hashlib.sha256()
    content = hashlib.sha256()

    for table in sorted(summary.by_table):
        for lsn, position in index.keys(table):
            holder = index.object_of((lsn, position)).key

            key = f"{table}\t{lsn}\t{position}\t{holder}"

            identity.update((key + "\n").encode("ascii"))

            # Read the stored hash from the pinned V1 index.
            value = index._transactions[lsn].hashes[position]

            content.update(
                f"{key}\t{value:016x}\n".encode("ascii")
            )

    return identity.hexdigest(), content.hexdigest()


output.mkdir(parents=True, exist_ok=False)

reference = {}

for name, (objects, expected) in cases.items():

    root = output / name
    root.mkdir()

    entries = []

    for key, (payload, rows) in sorted(objects.items()):
        relative = "base/" + key

        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)

        entries.append({
            "path": relative,
            "rows": rows,
            "bytes": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
        })

    manifest = {
        "source_db": source_db,
        "files": entries,
    }

    (root / "manifest.json").write_text(
        json.dumps(manifest, indent=2)
    )

    reader = LandingReader(
        ManifestSource(root, entries),
        "cdc/cdc_r01/",
    )

    try:
        index = build_index(
            reader, workers=2, source_db=source_db
        )

        index.require_complete()

    except Exception as error:
        actual = type(error).__name__

        assert actual == expected, (
            f"{name}: expected {expected}, got {actual}"
        )

        reference[name] = {
            "status": "REJECT",
            "error": actual,
        }

        print(f"{name}: {actual} VERIFIED")
        continue

    assert expected == "PASS", (
        f"{name}: unexpectedly accepted"
    )

    summary = index.summary()

    assert summary.unique_events == 7
    assert summary.incomplete == 0

    if name == "equal_duplicate":
        assert summary.events_read == 8
        assert summary.duplicates == 1

        key = (
            target["source"]["commit_lsn"],
            target["transaction"]["position"],
        )

        assert index.object_of(key).key == duplicate_key
    else:
        assert summary.events_read == 7
        assert summary.duplicates == 0

    identity, content = digests(index, summary)

    reference[name] = {
        "status": "PASS",
        "summary": asdict(summary),
        "identity_digest": identity,
        "content_digest": content,
    }

    print(
        f"{name}: PASS, "
        f"{summary.events_read} events, "
        f"{summary.unique_events} unique, "
        f"{summary.duplicates} duplicates"
    )

assert reference["clean"] == reference["concatenated_gzip"]

(output / "expected.json").write_text(
    json.dumps(reference, indent=2)
)

print(f"PYTHON PROBES VERIFIED: {len(reference)}")
print(f"Output: {output}")
