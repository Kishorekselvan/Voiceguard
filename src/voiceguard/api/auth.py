"""Lightweight token authentication and role-based authorization for VoiceGuard endpoints."""

import hmac

from fastapi import HTTPException, Request, status


def _extract_token(request: Request) -> str | None:
    api_key = request.headers.get("X-API-Key")
    if api_key and api_key.strip():
        return api_key.strip()
    auth_header = request.headers.get("Authorization")
    if auth_header:
        parts = auth_header.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
    return None


def _matches_token(candidate: str, expected: str | None) -> bool:
    if not expected:
        return False
    return hmac.compare_digest(candidate.encode("utf-8"), expected.encode("utf-8"))


def require_ingest_auth(request: Request) -> str:
    """Require dedicated ingestion credentials (API_INGEST_TOKEN) for transcript ingestion."""
    settings = request.app.state.settings
    if not settings.auth_enabled:
        return "auth_disabled"

    if not settings.api_ingest_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication is enabled but ingestion API token is not configured.",
        )

    token = _extract_token(request)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing API credentials (use Authorization: Bearer or X-API-Key).",
        )

    if _matches_token(token, settings.api_ingest_token):
        return "ingest"
    if _matches_token(token, settings.api_reviewer_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Dedicated ingestion credentials required; reviewer tokens cannot submit transcript events.",
        )
    if _matches_token(token, settings.api_workflow_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Dedicated ingestion credentials required; workflow tokens cannot submit transcript events.",
        )

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid API credentials.",
    )


def require_reviewer_auth(request: Request) -> str:
    """Require reviewer role for sensitive audit transcripts, violations, and admin controls."""
    settings = request.app.state.settings
    if not settings.auth_enabled:
        return "auth_disabled"

    if not settings.api_reviewer_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication is enabled but reviewer API token is not configured.",
        )

    token = _extract_token(request)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing reviewer API credentials.",
        )

    if _matches_token(token, settings.api_reviewer_token):
        return "reviewer"
    if _matches_token(token, settings.api_ingest_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Reviewer privileges required to access sensitive audit evidence.",
        )
    if _matches_token(token, settings.api_workflow_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Reviewer privileges required to access sensitive audit evidence.",
        )

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid reviewer API credentials.",
    )


def require_workflow_auth(request: Request) -> str:
    """Require dedicated workflow-engine credentials for operational state transitions."""
    settings = request.app.state.settings
    if not settings.auth_enabled:
        return "auth_disabled"

    if not settings.api_workflow_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication is enabled but workflow API token is not configured.",
        )

    token = _extract_token(request)
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing workflow API credentials (use Authorization: Bearer or X-API-Key).",
        )

    if _matches_token(token, settings.api_workflow_token):
        return "workflow"
    if _matches_token(token, settings.api_reviewer_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                "Dedicated workflow credentials required; "
                "reviewer tokens cannot assert operational workflow events."
            ),
        )
    if _matches_token(token, settings.api_ingest_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                "Dedicated workflow credentials required; "
                "transcript ingest callers cannot assert trusted workflow states."
            ),
        )

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid workflow API credentials.",
    )
