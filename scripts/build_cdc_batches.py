import gzip
import hashlib
import json
import shutil
from pathlib import Path

ROOT = Path("data/cdc/phase07")
OUTPUT = ROOT / "batches"

BATCHES = [
    (1, 1, 2, 21532899544, 21532904128, 3),
    (2, 2, 4, 21532904128, 21532905817, 4),
]


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def main():
    if shutil.disk_usage(ROOT).free < 10 * 1024**3:
        raise RuntimeError("Insufficient disk headroom")

    source_bytes = (ROOT / "source-effects.ndjson").read_bytes()

    if sha256(source_bytes) != (
        "b0f25e8b00c704dff6335bb3a41230b6d"
        "8fedac1a2b3c2339d2eec6f6dc73397"
    ):
        raise RuntimeError("Source ledger has changed")

    source = [
        (json.loads(line), line)
        for line in source_bytes.splitlines(keepends=True)
    ]

    decoded = []

    for path in sorted((ROOT / "landing").rglob("*.ndjson.gz")):
        with gzip.open(path, "rb") as file:
            for line in file:
                decoded.append((json.loads(line), line))

    decoded.sort(
        key=lambda item: (
            item[0]["source"]["commit_lsn"],
            item[0]["transaction"]["position"],
        )
    )

    if len(source) != 7 or len(decoded) != 7:
        raise RuntimeError("Unexpected original fixture count")

    OUTPUT.mkdir(exist_ok=False)

    for batch, tx_start, tx_end, start, end, expected in BATCHES:

        source_rows = [
            line for effect, line in source
            if tx_start <= effect["tx_order"] < tx_end
        ]

        decoded_rows = [
            line for event, line in decoded
            if start <= event["source"]["commit_lsn"] < end
        ]

        if len(source_rows) != expected:
            raise RuntimeError("Incorrect source boundary")

        if len(decoded_rows) != expected:
            raise RuntimeError("Incorrect decoded boundary")

        batch_id = sha256(
            f"spark_phase07/v1/{start}/{end}".encode()
        )

        directory = OUTPUT / f"batch-{batch:03d}"
        directory.mkdir()

        ledger = b"".join(source_rows)
        events = gzip.compress(
            b"".join(decoded_rows), mtime=0
        )

        (directory / "source-effects.ndjson").write_bytes(ledger)
        (directory / "decoded.ndjson.gz").write_bytes(events)

        manifest = {
            "batch_id": batch_id,
            "generation": "spark_phase07",
            "start_lsn_inclusive": start,
            "end_lsn_exclusive": end,
            "expected_count": expected,
            "source_sha256": sha256(ledger),
            "decoded_sha256": sha256(events),
        }

        (directory / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )

        print(
            f"Batch {batch}: {expected} changes, "
            f"ID {batch_id}"
        )


if __name__ == "__main__":
    main()
