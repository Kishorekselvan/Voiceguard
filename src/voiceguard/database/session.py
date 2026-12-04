"""Database engine, session factory, and Alembic migration runner."""

from collections.abc import Generator
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import Base


def create_db_engine(settings: Settings | None = None) -> Engine:
    """Create SQLAlchemy engine configured for PostgreSQL, file SQLite, or StaticPool :memory: SQLite."""
    cfg = settings or get_settings()
    url = cfg.database_url
    if url.startswith("sqlite"):
        kwargs: dict = {
            "connect_args": {"check_same_thread": False},
            "future": True,
        }
        if ":memory:" in url:
            kwargs["poolclass"] = StaticPool
        return create_engine(url, **kwargs)
    return create_engine(
        url,
        pool_size=cfg.db_pool_size,
        max_overflow=cfg.db_max_overflow,
        pool_pre_ping=True,
        future=True,
    )


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return a configured sessionmaker."""
    return sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)


def run_migrations(database_url: str | None = None, alembic_ini_path: str | Path = "alembic.ini") -> None:
    """Run Alembic migrations to head as the authoritative schema initialization mechanism."""
    url = database_url or get_settings().database_url
    if ":memory:" in url:
        # In-memory SQLite must be initialized on the active StaticPool engine via init_db(engine).
        return

    ini_path = Path(alembic_ini_path)
    if not ini_path.exists():
        ini_path = Path(__file__).resolve().parents[3] / "alembic.ini"
    alembic_cfg = Config(str(ini_path))
    alembic_cfg.set_main_option("sqlalchemy.url", url)
    if url.startswith("postgresql"):
        lock_engine = create_engine(url, future=True)
        try:
            with lock_engine.connect() as conn:
                conn.execute(text("SELECT pg_advisory_lock(847291)"))
                try:
                    command.upgrade(alembic_cfg, "head")
                finally:
                    conn.execute(text("SELECT pg_advisory_unlock(847291)"))
        finally:
            lock_engine.dispose()
    else:
        command.upgrade(alembic_cfg, "head")


def init_db(engine: Engine) -> None:
    """Create tables directly on an existing engine (used for StaticPool :memory: SQLite)."""
    Base.metadata.create_all(bind=engine)


def check_db_health(session: Session) -> bool:
    """Verify database connectivity."""
    session.execute(text("SELECT 1"))
    return True


def get_session_generator(session_factory: sessionmaker[Session]) -> Generator[Session]:
    """FastAPI dependency helper."""
    session = session_factory()
    try:
        yield session
    finally:
        session.close()
