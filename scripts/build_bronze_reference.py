import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq

from bronze.batches import (
    arrow_schema_of,
    events_to_arrow,
    sort_table,
)
from bronze.mapping import row_to_event
from bronze.schema import build_schema

source_db = "spark_phase07"
landing = Path("data/cdc/phase07/landing")
output = Path("runs/bronze-contract-pilot/python")

events = defaultdict(list)

for path in sorted(landing.rglob("*.ndjson.gz")):
    with gzip.open(path, "rt") as file:
        for line in file:
            event = json.loads(line)
            events[event["source"]["table"]].append(event)

assert sum(map(len, events.values())) == 7

output.mkdir(parents=True, exist_ok=False)

contract = {}


def canonical(event):
    return json.dumps(event, sort_keys=True)


for table, records in sorted(events.items()):
    schema = build_schema(table)

    contract[table] = [
        {
            "name": field.name,
            "type": str(field.field_type),
            "required": field.required,
        }
        for field in schema.fields
    ]

    arrow = events_to_arrow(
        records,
        arrow_schema_of(schema),
        source_db=source_db,
    )

    arrow = sort_table(arrow)

    path = output / f"{table}.parquet"

    pq.write_table(arrow, path, compression="snappy")

    restored = [
        row_to_event(table, row, source_db=source_db)
        for row in pq.read_table(path).to_pylist()
    ]

    assert Counter(map(canonical, records)) == \
        Counter(map(canonical, restored))

    print(f"{table}: {arrow.num_rows} rows, zero mismatches")

(output / "schema-contract.json").write_text(
    json.dumps(contract, indent=2) + "\n"
)

print("PYTHON REFERENCE VERIFIED")
