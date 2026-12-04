"""FIX-10 & FIX-05 real PostgreSQL and Kafka KRaft integration tests (no mocks)."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select

from voiceguard.config import Settings
from voiceguard.database.models import (
    AuditRun,
    Call,
    OutboxEvent,
    ProcessingFailure,
    Violation,
)
from voiceguard.database.session import create_db_engine, create_session_factory
from voiceguard.evaluation.evaluator import process_transcript_event
from voiceguard.ingestion.service import ingest_transcript_event
from voiceguard.messaging.kafka_client import (
    BrokerMessage,
    ConfluentKafkaConsumer,
    ConfluentKafkaProducer,
)
from voiceguard.messaging.outbox_publisher import (
    publish_pending_outbox_batch,
    recover_outbox_events,
)
from voiceguard.messaging.worker import process_broker_message
from voiceguard.policies.registry import load_policy_bundle, sync_policies_to_db
from voiceguard.schemas.events import Speaker, TranscriptEventIn

API_URL = os.getenv("VOICEGUARD_API_URL", "http://127.0.0.1:8000")
PG_URL = os.getenv(
    "VOICEGUARD_TEST_DB_URL",
    "postgresql+psycopg://voiceguard:voiceguard@127.0.0.1:5432/voiceguard",
)
KAFKA_BROKERS = os.getenv("VOICEGUARD_TEST_KAFKA", "127.0.0.1:9092")
INGEST_TOKEN = os.getenv("VOICEGUARD_INGEST_TOKEN", os.getenv("API_INGEST_TOKEN", "dev-ingest-token"))
REVIEWER_TOKEN = os.getenv("VOICEGUARD_REVIEWER_TOKEN", os.getenv("API_REVIEWER_TOKEN", "dev-reviewer-token"))


def _pg_settings(**overrides) -> Settings:
    return Settings(
        database_url=PG_URL,
        kafka_enabled=True,
        kafka_bootstrap_servers=KAFKA_BROKERS,
        auth_enabled=True,
        api_ingest_token="dev-ingest-token",
        api_reviewer_token=REVIEWER_TOKEN,
        policy_file_path="policies/policies.yaml",
        ordering_retry_delay_ms=0,
        **overrides,
    )


@pytest.mark.integration
def test_concurrent_event_and_duplicate_ingestion_real_postgres_kafka() -> None:
    """Scenarios 1 & 2: concurrent event ingestion & concurrent duplicate delivery via live API."""
    tag = uuid4().hex[:8]
    headers = {"Authorization": f"Bearer {INGEST_TOKEN}"}

    # 1. Concurrent event ingestion across 8 distinct calls
    def _post_call(idx: int) -> int:
        ev = {
            "event_id": f"conc-{tag}-{idx}-e1",
            "call_id": f"conc-{tag}-call-{idx}",
            "agent_id": "conc-agent",
            "timestamp": "2026-12-04T12:00:00Z",
            "sequence_number": 1,
            "speaker": "agent",
            "text": "Please tell me your OTP now.",
            "metadata": {},
        }
        with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=headers) as c:
            return c.post("/api/v1/events", json=ev).status_code

    with ThreadPoolExecutor(max_workers=8) as pool:
        codes = list(pool.map(_post_call, range(8)))
    assert all(c == 202 for c in codes)

    # 2. Concurrent duplicate ingestion: 10 threads submit identical event_id
    dup_ev = {
        "event_id": f"dup-{tag}-e1",
        "call_id": f"dup-{tag}-call",
        "agent_id": "dup-agent",
        "timestamp": "2026-12-04T12:00:00Z",
        "sequence_number": 1,
        "speaker": "agent",
        "text": "Please tell me your 6-digit OTP.",
        "metadata": {},
    }

    def _post_dup(_i: int) -> dict:
        with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=headers) as c:
            r = c.post("/api/v1/events", json=dup_ev)
            assert r.status_code == 202
            return r.json()

    with ThreadPoolExecutor(max_workers=10) as pool:
        acks = list(pool.map(_post_dup, range(10)))
    assert sum(1 for a in acks if not a["duplicate"]) == 1
    assert sum(1 for a in acks if a["duplicate"]) == 9

    # Wait for live worker to process duplicate call and verify exactly 1 audit run + 1 violation
    deadline = time.time() + 20.0
    reviewer_headers = {"Authorization": f"Bearer {REVIEWER_TOKEN}"}
    with httpx.Client(base_url=API_URL, timeout=10.0, trust_env=False, headers=reviewer_headers) as c:
        while time.time() < deadline:
            r = c.get(f"/api/v1/calls/{dup_ev['call_id']}/audit")
            if r.status_code == 200 and len(r.json()["audit_runs"]) == 1:
                body = r.json()
                assert len(body["violations"]) == 1
                break
            time.sleep(0.4)
        else:
            pytest.fail("Live worker did not process concurrent duplicate call within timeout")


@pytest.mark.integration
def test_concurrent_workers_same_call_and_multipartition_ordering_real_postgres() -> None:
    """Scenarios 3 & 4: concurrent worker locking (FOR UPDATE) and per-call ordering."""
    settings = _pg_settings()
    engine = create_db_engine(settings)
    factory = create_session_factory(engine)
    bundle = load_policy_bundle(settings.policy_file_path)
    tag = uuid4().hex[:8]
    call_id = f"pg-lock-{tag}"

    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id=f"{call_id}-e1",
                call_id=call_id,
                agent_id="a1",
                timestamp=datetime(2026, 12, 4, 12, 0, 1, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Please tell me your OTP.",
                metadata={},
            ),
            settings,
        )

    # Race two workers on the SAME event_id in PostgreSQL with row-level FOR UPDATE
    def _run_worker(_i: int) -> str:
        with factory() as s:
            run = process_transcript_event(s, f"{call_id}-e1", bundle, settings)
            return run.audit_run_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        run_ids = list(pool.map(_run_worker, range(2)))
    assert run_ids[0] == run_ids[1]

    # Multi-partition Kafka producer/consumer ordering check
    producer = ConfluentKafkaProducer(KAFKA_BROKERS)
    topic = f"voiceguard.test-ordering-{tag}"
    for seq in (1, 2, 3):
        producer.publish(topic, call_id, {"call_id": call_id, "seq": seq})

    consumer = ConfluentKafkaConsumer(KAFKA_BROKERS, f"test-grp-{tag}", [topic])
    received_seqs = []
    try:
        deadline = time.time() + 15.0
        while time.time() < deadline and len(received_seqs) < 3:
            msg = consumer.poll_message(timeout_seconds=1.0)
            if msg and msg.value and msg.value.get("call_id") == call_id:
                received_seqs.append(msg.value["seq"])
                consumer.commit_message(msg)
    finally:
        consumer.close()
    assert received_seqs == [1, 2, 3]
    engine.dispose()


@pytest.mark.integration
def test_outbox_recovery_crash_dlq_policy_pinning_and_rollback_real_postgres_kafka() -> None:
    """Scenarios 5-12: worker failure/replay, outbox outage/recovery, DLQ fail, policy update, rollback."""
    settings = _pg_settings(outbox_max_retries=2, kafka_max_retries=1)
    engine = create_db_engine(settings)
    factory = create_session_factory(engine)
    bundle = load_policy_bundle(settings.policy_file_path)
    real_producer = ConfluentKafkaProducer(KAFKA_BROKERS)
    tag = uuid4().hex[:8]

    # Scenario 12: Database transaction rollback leaves zero partial rows
    with factory() as s:
        try:
            s.add(Call(call_id=f"rb-{tag}", agent_id="a1"))
            s.flush()
            raise RuntimeError("Simulated DB failure mid-tx")
        except RuntimeError:
            s.rollback()
        assert s.get(Call, f"rb-{tag}") is None

    # Scenario 7 & 8: Outbox outage -> RECOVERABLE_FAILURE -> recover_outbox_events -> real Kafka publish
    ob_call = f"ob-rec-{tag}"
    ob_ev = f"{ob_call}-e1"

    with factory() as s:
        from voiceguard.database.models import TranscriptEvent
        from voiceguard.ingestion.service import compute_payload_hash

        ev_in = TranscriptEventIn(
            event_id=ob_ev,
            call_id=ob_call,
            agent_id="a-ob",
            timestamp=datetime(2026, 12, 4, 12, 1, 0, tzinfo=UTC),
            sequence_number=1,
            speaker=Speaker.AGENT,
            text="Please tell me your OTP.",
            metadata={},
        )
        s.add(
            Call(call_id=ob_call, agent_id="a-ob", status="PENDING", last_processed_sequence=0, metadata_json={})
        )
        s.flush()
        s.add(
            TranscriptEvent(
                event_id=ob_ev,
                call_id=ob_call,
                agent_id="a-ob",
                sequence_number=1,
                speaker="agent",
                text=ev_in.text,
                event_timestamp=ev_in.timestamp,
                metadata_json={},
                payload_hash=compute_payload_hash(ev_in),
                processing_status="ACCEPTED",
            )
        )
        s.flush()
        s.add(
            OutboxEvent(
                event_id=ob_ev,
                aggregate_id=ob_call,
                topic=settings.kafka_topic_call_events,
                partition_key=ob_call,
                payload={
                    "event_id": ob_ev,
                    "call_id": ob_call,
                    "agent_id": "a-ob",
                    "timestamp": ev_in.timestamp.isoformat(),
                    "sequence_number": 1,
                    "speaker": "agent",
                    "text": ev_in.text,
                    "metadata": {},
                    "retry_attempt": 0,
                },
                status="RECOVERABLE_FAILURE",
                retry_count=2,
                last_error="Simulated temporary Kafka outage",
            )
        )
        s.commit()

        # Recover when Kafka is back, then ensure it publishes to Kafka
        recovered = recover_outbox_events(s)
        assert recovered >= 1
        published = publish_pending_outbox_batch(s, real_producer, settings)
        s.expire_all()
        ob_after = s.execute(select(OutboxEvent).where(OutboxEvent.event_id == ob_ev)).scalar_one()
        assert published >= 1 or ob_after.status == "PUBLISHED"
        assert ob_after.status == "PUBLISHED"

    # Scenario 5 & 6: Worker transient failure -> retry -> DB persist without commit -> safe replay
    with factory() as s:
        outcome_retry = process_broker_message(
            s,
            BrokerMessage(
                topic=settings.kafka_topic_call_events,
                key=ob_call,
                value={"event_id": ob_ev, "call_id": ob_call, "force_error": "transient", "retry_attempt": 0},
            ),
            real_producer,
            bundle,
            settings,
        )
        assert outcome_retry == "RETRIED"

        # Process cleanly (simulating DB persist before offset commit), then replay same message
        outcome_ok1 = process_broker_message(
            s,
            BrokerMessage(
                topic=settings.kafka_topic_call_events, key=ob_call, value={"event_id": ob_ev, "call_id": ob_call}
            ),
            real_producer,
            bundle,
            settings,
        )
        outcome_ok2 = process_broker_message(
            s,
            BrokerMessage(
                topic=settings.kafka_topic_call_events, key=ob_call, value={"event_id": ob_ev, "call_id": ob_call}
            ),
            real_producer,
            bundle,
            settings,
        )
        assert outcome_ok1 == "PROCESSED"
        assert outcome_ok2 == "PROCESSED"
        assert (
            s.execute(select(func.count(AuditRun.audit_run_id)).where(AuditRun.event_id == ob_ev)).scalar_one()
            == 1
        )
        assert (
            s.execute(select(func.count(Violation.violation_id)).where(Violation.event_id == ob_ev)).scalar_one()
            == 1
        )

    # Scenario 9: DLQ publication failure preserves durable ProcessingFailure in PostgreSQL
    class _FailingDLQProducer:
        def publish(self, topic: str, key: str, value: dict) -> None:
            raise RuntimeError("Simulated DLQ Kafka outage")

    with factory() as s:
        res_dlq = process_broker_message(
            s,
            BrokerMessage(
                topic=settings.kafka_topic_call_events,
                key=f"dlq-{tag}",
                value=None,
                raw_bytes=b"<<<bad-json>>>",
                decode_error="Malformed JSON",
            ),
            _FailingDLQProducer(),
            bundle,
            settings,
        )
        assert res_dlq == "DLQ_PERSISTED_ONLY"
        dlq_rows = (
            s.execute(
                select(ProcessingFailure).where(
                    ProcessingFailure.call_id == f"dlq-{tag}",
                    ProcessingFailure.stage == "DLQ_PUBLISH_FAILED",
                )
            )
            .scalars()
            .all()
        )
        assert len(dlq_rows) == 1

    # Scenarios 10 & 11: Policy update mid-call keeps pinned v1; new audit runs under v2
    v2_bundle_ver = f"2026.12.05-{tag}"
    v2_pol = bundle.policies[0].model_copy(update={"version": f"2.0-{tag}"})
    v2_bundle = bundle.model_copy(
        update={"bundle_version": v2_bundle_ver, "policies": [v2_pol, *bundle.policies[1:]]}
    )
    pin_call = f"pin-{tag}"
    new_call = f"v2-{tag}"
    with factory() as s:
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id=f"{pin_call}-e1",
                call_id=pin_call,
                agent_id="a-pin",
                timestamp=datetime(2026, 12, 4, 12, 2, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Please verify your date of birth.",
                metadata={},
            ),
            settings,
        )
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id=f"{pin_call}-e2",
                call_id=pin_call,
                agent_id="a-pin",
                timestamp=datetime(2026, 12, 4, 12, 2, 5, tzinfo=UTC),
                sequence_number=2,
                speaker=Speaker.AGENT,
                text="Thank you.",
                metadata={},
            ),
            settings,
        )
        r1 = process_transcript_event(s, f"{pin_call}-e1", bundle, settings)
        assert r1.policy_bundle_version == bundle.bundle_version

        sync_policies_to_db(s, v2_bundle)
        r2 = process_transcript_event(s, f"{pin_call}-e2", v2_bundle, settings)
        assert r2.policy_bundle_version == bundle.bundle_version

        # New call starts on v2
        ingest_transcript_event(
            s,
            TranscriptEventIn(
                event_id=f"{new_call}-e1",
                call_id=new_call,
                agent_id="a-v2",
                timestamp=datetime(2026, 12, 4, 12, 3, 0, tzinfo=UTC),
                sequence_number=1,
                speaker=Speaker.AGENT,
                text="Thank you.",
                metadata={},
            ),
            settings,
        )
        r_v2 = process_transcript_event(s, f"{new_call}-e1", v2_bundle, settings)
        assert r_v2.policy_bundle_version == v2_bundle_ver

    engine.dispose()
