"""Confluent-compatible Schema Registry REST client.

Works against Confluent Schema Registry and against Apicurio Registry's
ccompat API (base URL = registry root + /apis/ccompat/v6).
Uses `requests` (already a runtime dependency -- see requirements.txt).
"""

from __future__ import annotations

from dataclasses import dataclass

import requests


class SchemaRegistryError(RuntimeError):
    pass


@dataclass(frozen=True)
class RegisteredSchema:
    subject: str
    version: int
    schema_id: int
    schema: str


class SchemaRegistryClient:
    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # -- low-level -------------------------------------------------------
    def _request(self, method: str, path: str, body: dict | None = None) -> dict:
        url = f"{self.base_url}{path}"
        headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
        try:
            if method == "GET":
                resp = requests.get(url, headers=headers, timeout=self.timeout)
            elif method == "POST":
                resp = requests.post(url, json=body, headers=headers, timeout=self.timeout)
            elif method == "PUT":
                resp = requests.put(url, json=body, headers=headers, timeout=self.timeout)
            elif method == "DELETE":
                resp = requests.delete(url, headers=headers, timeout=self.timeout)
            else:
                raise SchemaRegistryError(f"unsupported HTTP method: {method}")
        except requests.ConnectionError as exc:
            raise SchemaRegistryError(f"unreachable registry {url}: {exc}") from exc
        except requests.Timeout as exc:
            raise SchemaRegistryError(f"registry timeout {url}: {exc}") from exc
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"registry request failed {url}: {exc}") from exc
        if resp.status_code >= 400:  # surface registry error payloads
            detail = resp.text[:2000]
            raise SchemaRegistryError(f"{resp.status_code} {method} {url}: {detail}")
        return resp.json() if resp.text else {}

    # -- subjects / versions ---------------------------------------------
    def register_schema(self, subject: str, schema_json: str) -> int:
        """Register a schema under a subject; returns the global schema id.

        Idempotent: re-registering an identical schema returns the existing id.
        """
        resp = self._request("POST", f"/subjects/{subject}/versions", {"schema": schema_json})
        return int(resp["id"])

    def get_latest(self, subject: str) -> RegisteredSchema:
        resp = self._request("GET", f"/subjects/{subject}/versions/latest")
        return RegisteredSchema(
            subject=subject,
            version=int(resp["version"]),
            schema_id=int(resp["id"]),
            schema=resp["schema"],
        )

    def get_version(self, subject: str, version: int | str) -> RegisteredSchema:
        resp = self._request("GET", f"/subjects/{subject}/versions/{version}")
        return RegisteredSchema(
            subject=subject,
            version=int(resp["version"]),
            schema_id=int(resp["id"]),
            schema=resp["schema"],
        )

    def list_versions(self, subject: str) -> list[int]:
        resp = self._request("GET", f"/subjects/{subject}/versions")
        return [int(v) for v in resp]

    def list_subjects(self) -> list[str]:
        resp = self._request("GET", "/subjects")
        return list(resp)

    def get_schema_by_id(self, schema_id: int) -> str:
        resp = self._request("GET", f"/schemas/ids/{schema_id}")
        return resp["schema"]

    # -- compatibility -----------------------------------------------------
    def set_compatibility(self, subject: str, level: str) -> None:
        """level: BACKWARD | FORWARD | FULL | NONE ..."""
        self._request("PUT", f"/config/{subject}", {"compatibility": level})

    def test_compatibility(self, subject: str, schema_json: str) -> bool:
        resp = self._request(
            "POST", f"/compatibility/subjects/{subject}/versions/latest", {"schema": schema_json}
        )
        return bool(resp.get("is_compatible", False))

    def delete_subject(self, subject: str) -> None:
        self._request("DELETE", f"/subjects/{subject}")
