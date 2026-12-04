"""FastAPI application entrypoint and lifecycle management."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from voiceguard import __version__
from voiceguard.api.routes import router
from voiceguard.config import Settings, get_settings, validate_runtime_config
from voiceguard.database.session import create_db_engine, create_session_factory, init_db, run_migrations
from voiceguard.observability.logging import configure_logging, get_logger
from voiceguard.observability.redis_cache import RedisCacheClient
from voiceguard.policies.registry import load_policy_bundle, sync_policies_to_db
from voiceguard.stt.service import FasterWhisperSTTService

logger = get_logger(__name__)


def create_app(custom_settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    settings = custom_settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging(settings.log_level)
        validate_runtime_config(settings)
        engine = create_db_engine(settings)
        if ":memory:" in settings.database_url:
            init_db(engine)
        else:
            run_migrations(settings.database_url)
        session_factory = create_session_factory(engine)
        bundle = load_policy_bundle(settings.policy_file_path)
        with session_factory() as session:
            sync_policies_to_db(session, bundle)

        app.state.settings = settings
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.policy_bundle = bundle
        app.state.redis_cache = RedisCacheClient(settings)
        app.state.stt_service = FasterWhisperSTTService(settings)

        logger.info(
            "VoiceGuard API started",
            extra={
                "extra_data": {
                    "version": __version__,
                    "policy_bundle_version": bundle.bundle_version,
                    "ai_enabled": settings.ai_enabled,
                    "auth_enabled": settings.auth_enabled,
                    "redis_enabled": settings.redis_enabled,
                }
            },
        )
        yield
        engine.dispose()

    app = FastAPI(
        title="VoiceGuard Compliance & Safety Auditing API",
        version=__version__,
        description=(
            "Autonomous voice-agent compliance auditing and safety validation platform. "
            "Prototype policies are illustrative assumptions (approved_by_yubi=false)."
        ),
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://127.0.0.1:5173", "http://localhost:5173"],
        allow_credentials=False,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "X-API-Key", "Content-Type"],
    )
    app.include_router(router)
    return app


app = create_app()
