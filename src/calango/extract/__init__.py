"""FakeStore extraction package."""

import os
import random
import time
from enum import StrEnum

import httpx


class Entity(StrEnum):
    USERS = "users"
    PRODUCTS = "products"
    CARTS = "carts"


class ExtractError(RuntimeError):
    """FakeStore request or response failed."""


def fetch_entity(entity: Entity) -> list[dict]:
    """Fetch and validate one FakeStore collection."""
    try:
        attempts = int(os.getenv("CALANGO_API_MAX_ATTEMPTS", "5"))
    except ValueError as exc:
        raise ExtractError("CALANGO_API_MAX_ATTEMPTS must be an integer") from exc
    if not 1 <= attempts <= 5:
        raise ExtractError("CALANGO_API_MAX_ATTEMPTS must be between 1 and 5")

    with httpx.Client(
        base_url=os.getenv("CALANGO_API_BASE_URL", "https://fakestoreapi.com"),
        timeout=10.0,
        headers={"User-Agent": "calango-pipeline", "Accept": "application/json"},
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
            time.sleep(0.5 * 2**attempt + random.uniform(0, 0.5))
