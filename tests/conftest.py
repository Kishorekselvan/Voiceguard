"""Shared pytest fixtures for VoiceGuard unit and invariant test suites."""

from pathlib import Path

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from voiceguard.config import Settings
from voiceguard.database.models import Base
from voiceguard.policies.registry import PolicyBundle, load_policy_bundle, sync_policies_to_db

ROOT_DIR = Path(__file__).resolve().parent.parent
POLICY_PATH = ROOT_DIR / "policies" / "policies.yaml"


@pytest.fixture()
def settings() -> Settings:
    return Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_enabled=False,
        ai_enabled=False,
        ai_required=False,
        redis_enabled=False,
        policy_file_path=str(POLICY_PATH),
        ordering_retry_delay_ms=0,
    )


@pytest.fixture()
def policy_bundle() -> PolicyBundle:
    return load_policy_bundle(POLICY_PATH)


@pytest.fixture()
def db_engine():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        future=True,
    )
    Base.metadata.create_all(bind=engine)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture()
def session_factory(db_engine, policy_bundle: PolicyBundle) -> sessionmaker[Session]:
    factory = sessionmaker(bind=db_engine, autoflush=False, autocommit=False, expire_on_commit=False)
    with factory() as session:
        sync_policies_to_db(session, policy_bundle)
    return factory


@pytest.fixture()
def db_session(session_factory: sessionmaker[Session]) -> Session:
    session = session_factory()
    try:
        yield session
    finally:
        session.close()
