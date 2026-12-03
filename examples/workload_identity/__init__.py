"""Workload identity token providers for the example worker."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from pathlib import Path

    from fitz_py import TokenProvider


def require_fresh(token: str | None, expiry: datetime | None) -> str:
    if expiry is not None and expiry.tzinfo is None:
        expiry = expiry.replace(tzinfo=UTC)
    if (
        not token
        or not token.strip()
        or expiry is None
        or expiry <= datetime.now(UTC) + timedelta(seconds=30)
    ):
        raise ValueError("The identity provider returned no usable token")
    return token


def aws_provider(sts: Any, audience: str) -> TokenProvider:  # noqa: ANN401 -- optional SDK
    async def acquire() -> str:
        response = await asyncio.to_thread(
            sts.get_web_identity_token,
            Audience=[audience],
            SigningAlgorithm="RS256",
            DurationSeconds=300,
        )
        return require_fresh(response.get("WebIdentityToken"), response.get("Expiration"))

    return acquire


def azure_provider(credential: Any, scope: str) -> TokenProvider:  # noqa: ANN401 -- optional SDK
    async def acquire() -> str:
        response = await credential.get_token(scope)
        return require_fresh(response.token, datetime.fromtimestamp(response.expires_on, UTC))

    return acquire


def google_provider(audience: str) -> TokenProvider:
    def request_token() -> str:
        import requests
        from google.auth.compute_engine import IDTokenCredentials
        from google.auth.transport.requests import Request

        with requests.Session() as session:
            session.trust_env = False
            request = Request(session=session)
            credential = IDTokenCredentials(request, audience, use_metadata_identity_endpoint=True)
            credential.refresh(request)
            return require_fresh(credential.token, credential.expiry)

    async def acquire() -> str:
        return await asyncio.to_thread(request_token)

    return acquire


def projected_provider(path: Path) -> TokenProvider:
    async def acquire() -> str:
        token = (await asyncio.to_thread(path.read_text, encoding="utf-8")).strip()
        if not token:
            raise ValueError("The projected ServiceAccount token file is empty")
        return token

    return acquire


def is_wss(endpoint: str) -> bool:
    url = urlsplit(endpoint)
    return url.scheme == "wss" and bool(url.hostname) and url.username is None
