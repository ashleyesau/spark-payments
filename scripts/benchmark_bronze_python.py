import hashlib
import json
import sys
import time
import os
from collections import defaultdict
from itertools import zip_longest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from bronze.batches import arrow_schema_of, events_to_arrow, sort_table
from bronze.mapping import row_to_event
from bronze.schema import build_schema
from cdc.dedup import events_in

action, scope, destination = sys.argv[1:]

assert action in {"transform", "verify"}
assert scope in {"full", "base", "increment"}

pa.set_cpu_count(2)
pa.set_io_thread_count(2)

root = Path(os.environ.get(
    "BRONZE_BENCH_ROOT",
    "data/cdc/phase07/bench-100k",
))
output = Path(destination)
manifest = json.loads((root / "manifest.json").read_text())
source_db = manifest["source_db"]

groups = defaultdict(list)

for item in manifest["files"]:
    parts = Path(item["path"]).parts

    if scope == "full" or parts[0] == scope:
        groups[parts[3]].append(item)

for items in groups.values():
    items.sort(key=lambda item: item["path"])

expected_total = sum(
    item["rows"]
    for items in groups.values()
    for item in items
)


def expected_events(items):
    for item in items:
        payload = (root / item["path"]).read_bytes()

        assert hashlib.sha256(payload).hexdigest() == item["sha256"]

        yield from events_in(payload)


def canonical(event):
    return json.dumps(event, sort_keys=True, separators=(",", ":"))


if action == "transform":
    schemas = {
        table: arrow_schema_of(build_schema(table))
        for table in groups
    }

    output.mkdir(parents=True, exist_ok=False)

    start = time.perf_counter()
    cpu_start = time.process_time()

    total = 0

    for table, items in sorted(groups.items()):
        chunks = []

        for item in items:
            payload = (root / item["path"]).read_bytes()

            arrow = events_to_arrow(
                events_in(payload),
                schemas[table],
                source_db=source_db,
            )

            chunks.append(arrow)

        combined = sort_table(pa.concat_tables(chunks))

        pq.write_table(
            combined,
            output / f"{table}.parquet",
            compression="snappy",
        )

        total += combined.num_rows

    elapsed = time.perf_counter() - start
    cpu = time.process_time() - cpu_start

    assert total == expected_total

    print("Scope:", scope)
    print("Rows:", total)
    print(f"Elapsed seconds: {elapsed:.3f}")
    print(f"CPU seconds: {cpu:.3f}")
    print(f"Rows/sec: {total / elapsed:.2f}")
    print("Input bytes:", sum(
        item["bytes"]
        for items in groups.values()
        for item in items
    ))
    print("Output bytes:", sum(
        p.stat().st_size for p in output.glob("*.parquet")
    ))

else:
    def actual_events(table):
        parquet = pq.ParquetFile(output / f"{table}.parquet")

        for batch in parquet.iter_batches(batch_size=4096):
            for row in batch.to_pylist():
                yield row_to_event(
                    table, row, source_db=source_db
                )

    total = 0

    for table, items in sorted(groups.items()):
        count = 0

        for expected, actual in zip_longest(
            expected_events(items),
            actual_events(table),
        ):
            assert expected is not None and actual is not None
            assert canonical(expected) == canonical(actual)

            count += 1

        total += count
        print(f"{table}: {count} rows, zero mismatches")

    assert total == expected_total

    print("PYTHON BENCHMARK OUTPUT VERIFIED")
