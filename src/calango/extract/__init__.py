"""FakeStore extraction package."""

import random
import time
from enum import StrEnum

import httpx

from calango.config import ApiSettings, get_settings


class Entity(StrEnum):
    USERS = "users"
    PRODUCTS = "products"
    CARTS = "carts"


class ExtractError(RuntimeError):
    """FakeStore request or response failed."""


def fetch_entity(entity: Entity) -> list[dict]:
    """Fetch and validate one FakeStore collection."""
    return fetch_entity_with_settings(entity, get_settings().api)


def fetch_entity_with_settings(entity: Entity, settings: ApiSettings) -> list[dict]:
    """Fetch a FakeStore collection using explicitly supplied settings."""
    attempts = settings.max_retries + 1

    with httpx.Client(
        base_url=str(settings.base_url),
        timeout=settings.timeout_seconds,
        headers={"User-Agent": settings.user_agent, "Accept": "application/json"},
    ) as client:
        for attempt in range(attempts):
            try:
                response = client.get(f"/{entity.value}")
                response.raise_for_status()
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                if (status != 429 and not 500 <= status < 600) or attempt + 1 == attempts:
                    raise ExtractError(f"FakeStore {entity}: HTTP {status}") from exc
            except httpx.RequestError as exc:
                if attempt + 1 == attempts:
                    raise ExtractError(f"FakeStore {entity}: request failed") from exc
            else:
                try:
                    records = response.json()
                except ValueError as exc:
                    raise ExtractError(f"FakeStore {entity}: invalid JSON") from exc
                if not isinstance(records, list) or any(
                    not isinstance(record, dict) or "id" not in record for record in records
                ):
                    raise ExtractError(f"FakeStore {entity}: expected a list of objects with id")
                return records
            time.sleep(0.5 * 2 ** min(attempt, 6) + random.uniform(0, 0.5))
