"""FIX-09 & FIX-12 tests: demo assertion validator and Alembic migrations on fresh/upgraded DBs."""

import copy
import json
from pathlib import Path

from alembic import command
from alembic.config import Config
from scripts.run_demo import validate_demo_results
from sqlalchemy import create_engine, inspect, text

from voiceguard.database.session import run_migrations


def test_demo_validator_catches_intentional_mismatches() -> None:
    scenarios = json.loads(Path("data/samples/synthetic_conversations.json").read_text(encoding="utf-8"))
    completed = {}
    for sc in scenarios:
        cid = sc["events"][0]["call_id"]
        viols = []
        for idx, exp in enumerate(sc["expected_violations"]):
            # Anchor matching substring in first or matching event
            target_ev = next(ev for ev in sc["events"] if exp["evidence_substring"].lower() in ev["text"].lower())
            pos = target_ev["text"].lower().index(exp["evidence_substring"].lower())
            viols.append(
                {
                    "violation_id": f"v-{cid}-{idx}",
                    "event_id": target_ev["event_id"],
                    "rule_id": f"R-{idx}",
                    "policy_id": exp["policy_id"],
                    "severity": exp["severity"],
                    "status": exp["status"],
                    "speaker": exp["speaker"],
                    "evidence_text": target_ev["text"][pos : pos + len(exp["evidence_substring"])],
                    "start_offset": pos,
                    "end_offset": pos + len(exp["evidence_substring"]),
                }
            )
        completed[cid] = {
            "call": {
                "status": sc["expected_call_status"],
                "last_processed_sequence": len(sc["events"]),
            },
            "audit_runs": [
                {"event_id": ev["event_id"], "final_status": sc["expected_call_status"]}
                for ev in sc["events"]
            ],
            "violations": viols,
        }

    # Baseline valid data -> zero failures
    assert validate_demo_results(scenarios, completed) == []

    # Intentional mismatch -> nonzero failures returned!
    broken = copy.deepcopy(completed)
    broken["call-demo-violation-002"]["call"]["status"] = "COMPLIANT"
    broken["call-demo-privacy-003"]["violations"][0]["start_offset"] = 999
    failures = validate_demo_results(scenarios, broken)
    assert len(failures) >= 2


def test_alembic_fresh_and_incremental_upgrade(tmp_path: Path) -> None:
    db_path = tmp_path / "alembic_test.db"
    db_url = f"sqlite+pysqlite:///{db_path.as_posix()}"

    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)

    # Upgrade to 0001_initial first (previous schema)
    command.upgrade(cfg, "0001_initial")
    engine = create_engine(db_url)
    with engine.connect() as conn:
        ver = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert ver == "0001_initial"
    engine.dispose()

    # Upgrade to head via run_migrations()
    run_migrations(db_url)
    engine2 = create_engine(db_url)
    inspector = inspect(engine2)
    cols = {col["name"] for col in inspector.get_columns("outbox_events")}
    assert {"locked_at", "locked_by", "lease_token"}.issubset(cols)
    tables = set(inspector.get_table_names())
    assert {
        "workflow_events",
        "audit_result_outbox",
        "policy_bundles",
        "ai_review_tasks",
        "batch_jobs",
        "batch_items",
    }.issubset(tables)
    with engine2.connect() as conn:
        ver_head = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        assert ver_head == "0005_batch_ingestion"
    engine2.dispose()
