import gzip
import json
from pathlib import Path

ROOT = Path("data/cdc/phase07")
LANDING = ROOT / "landing"
OUTPUT = ROOT / "faults"

MODES = {
    "missing": 6,
    "duplicate": 8,
    "altered_after": 7,
    "altered_before": 7,
    "substitution": 7,
}


def main():
    paths = sorted(LANDING.rglob("*.ndjson.gz"))

    if len(paths) != 5:
        raise RuntimeError("Expected five original files")

    OUTPUT.mkdir(exist_ok=False)

    for mode, expected_count in MODES.items():
        total = 0
        mutations = 0

        for path in paths:
            with gzip.open(path, "rt") as file:
                events = [json.loads(line) for line in file]

            result = []

            for event in events:
                table = event["source"]["table"]

                is_payment = (
                    table == "merchant_transactions"
                    and event["after"]["transaction_id"] == "P002"
                )

                is_loan_update = (
                    table == "loan_applications"
                    and event["op"] == "u"
                )

                if is_payment:
                    if mode == "missing":
                        mutations += 1
                        continue

                    if mode == "duplicate":
                        result.append(event)
                        mutations += 1

                    if mode == "altered_after":
                        event["after"]["amount_minor"] += 1
                        mutations += 1

                    if mode == "substitution":
                        event["after"]["transaction_id"] = "P003"
                        mutations += 1

                if is_loan_update and mode == "altered_before":
                    event["before"]["requested_amount"] += 1
                    mutations += 1

                result.append(event)

            target = OUTPUT / mode / path.relative_to(LANDING)
            target.parent.mkdir(parents=True, exist_ok=True)

            data = "".join(
                json.dumps(event) + "\n"
                for event in result
            ).encode("utf-8")

            with target.open("xb") as file:
                file.write(gzip.compress(data, mtime=0))

            total += len(result)

        if total != expected_count or mutations != 1:
            raise RuntimeError(f"Unexpected fixture: {mode}")

        print(f"{mode}: {total} events, {mutations} mutation")


if __name__ == "__main__":
    main()
