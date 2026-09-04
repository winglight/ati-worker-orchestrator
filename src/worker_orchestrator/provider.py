from __future__ import annotations

from typing import Any

import httpx


class VastAiProvider:
    def __init__(
        self, api_key: str | None, *, base_url: str = "https://console.vast.ai/api/v0"
    ) -> None:
        self.api_key = str(api_key or "").strip()
        self.base_url = base_url.rstrip("/")

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)

    def _headers(self) -> dict[str, str]:
        if not self.enabled:
            raise RuntimeError("vast_ai_not_configured")
        return {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}

    async def search_offers(
        self, filters: dict[str, Any], *, limit: int, instance_type: str
    ) -> dict[str, Any]:
        body = {
            **filters,
            "verified": filters.get("verified", {"eq": True}),
            "rentable": filters.get("rentable", {"eq": True}),
            "rented": filters.get("rented", {"eq": False}),
            "type": instance_type,
            "limit": limit,
        }
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.post(
                f"{self.base_url}/bundles/", headers=self._headers(), json=body
            )
        response.raise_for_status()
        return response.json()

    async def create_instance(self, offer_id: int, body: dict[str, Any]) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=60) as client:
            response = await client.put(
                f"{self.base_url}/asks/{offer_id}/", headers=self._headers(), json=body
            )
        response.raise_for_status()
        return response.json()

    async def list_instances(self) -> list[dict[str, Any]]:
        """Return all provider instances for reconciliation."""

        endpoint = self.base_url.removesuffix("/v0") + "/v1/instances/"
        instances: list[dict[str, Any]] = []
        after_token: str | None = None
        for _ in range(100):
            params: dict[str, Any] = {
                "limit": 25,
                "select_cols": (
                    '["id","label","actual_status","intended_status",'
                    '"status_msg","image_uuid","dph_total","client_run_time"]'
                ),
            }
            if after_token:
                params["after_token"] = after_token
            async with httpx.AsyncClient(timeout=30) as client:
                response = await client.get(
                    endpoint,
                    headers=self._headers(),
                    params=params,
                )
            response.raise_for_status()
            payload = response.json()
            instances.extend(payload.get("instances") or ())
            after_token = payload.get("next_token")
            if not after_token:
                break
        else:
            raise RuntimeError("vast_ai_instance_pagination_limit_exceeded")
        return instances

    async def manage_instance(self, instance_id: int, state: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.put(
                f"{self.base_url}/instances/{instance_id}/",
                headers=self._headers(),
                json={"state": state},
            )
        response.raise_for_status()
        return response.json()

    async def destroy_instance(self, instance_id: int) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.delete(
                f"{self.base_url}/instances/{instance_id}/", headers=self._headers()
            )
        response.raise_for_status()
        return response.json()
