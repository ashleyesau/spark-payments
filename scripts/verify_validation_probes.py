import hashlib
import json
import os
import re
import shutil
import subprocess
import sys

from pathlib import Path


root = Path(sys.argv[1]).resolve()
output = Path(sys.argv[2]).resolve()

expected = json.loads(
    (root / "expected.json").read_text()
)

spark = (
    Path.home()
    / "tools/spark-3.5.10-bin-hadoop3/bin/spark-submit"
)

jar = Path(
    "target/scala-2.12/spark-payments_2.12-0.1.0.jar"
).resolve()

bc_jar = Path(os.environ["BC_JAR"]).resolve()

assert spark.is_file()
assert jar.is_file()
assert bc_jar.is_file()

output.mkdir(parents=True, exist_ok=False)

events = output / "events"
events.mkdir()

tmp = output / "tmp"
tmp.mkdir()

failure_markers = {
    "conflicting_duplicate": "CONFLICTING_DUPLICATE",
    "missing_position": "INCOMPLETE_TRANSACTIONS",
    "inconsistent_size": "INCOMPLETE_TRANSACTIONS",
    "wrong_column_order": "INVALID_AFTER_COLUMN_ORDER",
    "invalid_type": "INVALID_EVENT",
    "outside_lsn_range": "EVENT_OUTSIDE_OBJECT_LSN_RANGE",
    "invalid_structure": "event fields differ from contract",
    "missing_line_feed": "NDJSON must end with a line feed",
    "trailing_gzip_garbage": "INVALID_OBJECT_FRAME",
    "trailing_json": "Trailing token",
}

results = {}

for name, reference in expected.items():

    assert shutil.disk_usage("/").free >= 10 * 1024**3, (
        "Insufficient disk space"
    )

    case_root = root / name

    manifest = json.loads(
        (case_root / "manifest.json").read_text()
    )

    for item in manifest["files"]:
        payload = (case_root / item["path"]).read_bytes()

        assert len(payload) == item["bytes"]
        assert hashlib.sha256(payload).hexdigest() == item["sha256"]

    env = os.environ.copy()
    env["BRONZE_BENCH_ROOT"] = str(case_root)

    command = [
        str(spark),
        "--class", "BenchmarkValidationScala",
        "--master", "local[2]",
        "--driver-memory", "1600m",
        "--jars", str(bc_jar),
        "--conf", "spark.sql.shuffle.partitions=2",
        "--conf", "spark.sql.session.timeZone=UTC",
        "--conf", "spark.sql.adaptive.enabled=true",
        "--conf",
        "spark.sql.sources.parallelPartitionDiscovery.threshold=1000",
        "--conf", "spark.eventLog.enabled=true",
        "--conf", f"spark.eventLog.dir={events.as_uri()}",
        "--conf", f"spark.local.dir={tmp}",
        str(jar),
        "full",
        "general",
    ]

    log = output / f"{name}.log"

    print(f"Running {name}...", flush=True)

    with log.open("x") as f:
        process = subprocess.run(
            command,
            env=env,
            stdout=f,
            stderr=subprocess.STDOUT,
        )

    text = log.read_text(errors="replace")

    try:

        if reference["status"] == "PASS":

            assert process.returncode == 0
            assert "SCALA VALIDATION VERIFIED" in text

            start = re.search(
                r'(?m)^\{\s*"objects"\s*:',
                text,
            )

            assert start is not None

            summary, _ = json.JSONDecoder().raw_decode(
                text[start.start():]
            )

            identity = re.search(
                r"(?m)^Identity digest: ([0-9a-f]{64})$",
                text,
            ).group(1)

            content = re.search(
                r"(?m)^Content digest: ([0-9a-f]{64})$",
                text,
            ).group(1)

            assert summary == reference["summary"]
            assert identity == reference["identity_digest"]
            assert content == reference["content_digest"]

            print(
                f"{name}: PASS, exact summary and digests",
                flush=True,
            )

        else:

            assert process.returncode != 0
            assert "SCALA VALIDATION FAILED" in text
            assert "SCALA VALIDATION VERIFIED" not in text
            assert failure_markers[name] in text

            print(
                f"{name}: EXPECTED REJECTION VERIFIED",
                flush=True,
            )

    except Exception:
        print(f"UNEXPECTED RESULT: {name}")
        print(f"Log: {log}")
        print("\n".join(text.splitlines()[-40:]))
        raise

    results[name] = {
        "status": reference["status"],
        "exit_code": process.returncode,
        "log": str(log),
    }

(output / "results.json").write_text(
    json.dumps(results, indent=2)
)

print(f"ALL SCALA PROBES VERIFIED: {len(results)}")
print(f"Evidence: {output}")
