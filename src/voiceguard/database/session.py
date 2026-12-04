"""Database engine, session factory, and schema initialization."""

from collections.abc import Generator

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from voiceguard.config import Settings, get_settings
from voiceguard.database.models import Base


def create_db_engine(settings: Settings | None = None) -> Engine:
    """Create SQLAlchemy engine configured for PostgreSQL or SQLite."""
    cfg = settings or get_settings()
    url = cfg.database_url
    if url.startswith("sqlite"):
        return create_engine(
            url,
            connect_args={"check_same_thread": False},
            future=True,
        )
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


def init_db(engine: Engine) -> None:
    """Create all tables idempotently."""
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
