import json
import os
import hashlib
import shutil
from pathlib import Path
from datetime import datetime, date, timezone
from decimal import Decimal

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "data/cdc/phase07"

KEYS = {
    "merchants": ["merchant_id", "snapshot_at"],
    "merchant_transactions": ["transaction_id"],
    "loan_applications": ["application_id"],
    "loan_repayments": ["repayment_id"],
    "risk_events": ["alert_id"],
}


def normalize(value):
    if isinstance(value, datetime):
        return (
            value.astimezone(timezone.utc)
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {k: normalize(v) for k, v in value.items()}
    if isinstance(value, list):
        return [normalize(v) for v in value]
    return value


def insert(conn, table, **values):
    query = sql.SQL(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING *"
    ).format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, values)),
        sql.SQL(", ").join(
            sql.Placeholder() for _ in values
        ),
    )

    cursor = conn.execute(query, tuple(values.values()))

    if cursor.rowcount != 1:
        raise RuntimeError("Expected exactly one inserted row")

    return table, "c", None, normalize(cursor.fetchone())


def record_effects(conn, tx_order, effects):
    xid = conn.execute("""
        SELECT pg_current_xact_id()::text::bigint
               % 4294967296 AS xid
    """).fetchone()["xid"]

    for position, (table, op, before, after) in enumerate(effects):
        key = {column: after[column] for column in KEYS[table]}

        conn.execute("""
            INSERT INTO lab_source_effects
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            tx_order,
            xid,
            position,
            len(effects),
            table,
            op,
            Jsonb(key),
            Jsonb(before) if before is not None else None,
            Jsonb(after),
        ))


def main():
    if OUTPUT.exists():
        raise RuntimeError("Fixture output already exists")

    if shutil.disk_usage(ROOT).free < 10 * 1024**3:
        raise RuntimeError("Insufficient disk headroom")

    with psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname="spark_phase07",
        user="sim",
        password=os.environ["SPARK_PAYMENTS_DB_PASSWORD"],
        autocommit=True,
        row_factory=dict_row,
    ) as conn:

        for table in KEYS:
            count = conn.execute(
                sql.SQL("SELECT count(*) AS n FROM {}")
                .format(sql.Identifier(table))
            ).fetchone()["n"]

            if count != 0:
                raise RuntimeError(f"{table} is not empty")

        conn.execute("""
            CREATE TABLE lab_source_effects (
                tx_order INTEGER NOT NULL,
                source_xid BIGINT NOT NULL,
                position INTEGER NOT NULL,
                size INTEGER NOT NULL,
                table_name TEXT NOT NULL,
                op TEXT NOT NULL CHECK (op IN ('c', 'u')),
                business_key JSONB NOT NULL,
                before_image JSONB,
                after_image JSONB NOT NULL,
                PRIMARY KEY (source_xid, position),
                CHECK (position >= 0 AND position < size)
            )
        """)

        # Transaction 1
        with conn.transaction():
            effects = [
                insert(
                    conn, "merchants",
                    merchant_id="M001",
                    archetype="tutor",
                    province="western_cape",
                    onboarded_at="2025-01-01 08:00:00+00",
                    snapshot_at="2025-03-01 21:00:00+00",
                ),
                insert(
                    conn, "merchant_transactions",
                    transaction_id="P001",
                    merchant_id="M001",
                    event_type="payment",
                    channel="card_present",
                    status="completed",
                    amount_minor=12500,
                    created_at="2025-03-01 22:30:12.345678+00",
                ),
                insert(
                    conn, "loan_applications",
                    application_id="L001",
                    merchant_id="M001",
                    applicant_user_id="U001",
                    business_id="B001",
                    application_channel="app",
                    submission_ts="2025-03-01 22:45:00+00",
                    requested_amount=100000,
                    requested_term_months=12,
                    decision="approved",
                    approved_amount=100000,
                    approved_term_months=12,
                    total_cost_percent=Decimal("0.0700"),
                    decline_reasons=[],
                    fica_status="pass",
                ),
            ]

            record_effects(conn, 1, effects)

        # Transaction 2
        with conn.transaction():
            payment = insert(
                conn, "merchant_transactions",
                transaction_id="P002",
                merchant_id="M001",
                event_type="payment",
                channel="card_present",
                status="completed",
                amount_minor=34000,
                created_at="2025-03-02 08:10:00+00",
            )

            before = conn.execute("""
                SELECT * FROM loan_applications
                WHERE application_id = 'L001'
                FOR UPDATE
            """).fetchone()

            cursor = conn.execute("""
                UPDATE loan_applications
                SET disbursed_at = '2025-03-02 08:00:00+00',
                    disbursement_amount_minor = 100000
                WHERE application_id = 'L001'
                RETURNING *
            """)

            if cursor.rowcount != 1 or before is None:
                raise RuntimeError("Expected exactly one loan update")

            loan_update = (
                "loan_applications",
                "u",
                normalize(before),
                normalize(cursor.fetchone()),
            )

            risk = insert(
                conn, "risk_events",
                alert_id="A001",
                entity_type="transaction",
                entity_id="P002",
                merchant_id="M001",
                rule_id="rule-large-txn",
                rule_type="large_txn_flag",
                risk_score=15,
                action="flag_review",
                action_ts="2025-03-02 08:11:00+00",
            )

            record_effects(conn, 2, [payment, loan_update, risk])

        # Transaction 3
        with conn.transaction():
            repayment = insert(
                conn, "loan_repayments",
                repayment_id="R001",
                loan_id="L001",
                merchant_id="M001",
                installment_number=1,
                due_date="2025-04-02",
                principal_due=10000,
                interest_due=700,
                total_due=10700,
                outstanding_before=100000,
                outstanding_after=100000,
                collection_status="unpaid_nsf",
            )

            record_effects(conn, 3, [repayment])

        ledger = conn.execute("""
            SELECT * FROM lab_source_effects
            ORDER BY tx_order, position
        """).fetchall()

        latest_loan = conn.execute("""
            SELECT * FROM loan_applications
            WHERE application_id = 'L001'
        """).fetchone()

    if len(ledger) != 7:
        raise RuntimeError("Expected seven source effects")

    OUTPUT.mkdir(parents=True, exist_ok=False)

    ledger_path = OUTPUT / "source-effects.ndjson"

    with ledger_path.open("x") as file:
        for effect in ledger:
            file.write(
                json.dumps(effect, sort_keys=True) + "\n"
            )

    with (OUTPUT / "loan-current.json").open("x") as file:
        json.dump(normalize(latest_loan), file, indent=2)

    print("Source effects:", len(ledger))

    for effect in ledger:
        print(
            effect["source_xid"],
            effect["position"],
            effect["table_name"],
            effect["op"],
        )

    print("Ledger SHA256:",
          hashlib.sha256(ledger_path.read_bytes()).hexdigest())

    print("Fixture directory:", OUTPUT)


if __name__ == "__main__":
    main()
