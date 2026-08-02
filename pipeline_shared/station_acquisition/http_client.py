from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

import httpx

from .io_utils import atomic_write_json, sanitize_url, sha256_file


@dataclass
class SavedResponse:
    path: Path
    status_code: int
    content_type: str
    final_url: str
    sha256: str
    headers_path: Path


class AcquisitionHttpClient:
    def __init__(
        self,
        user_agent: str = "AAACDEIM-station-acquisition/1.0",
        timeout_sec: float = 60.0,
        max_retries: int = 4,
        min_pause_sec: float = 0.25,
        verify_ssl: bool = True,
    ) -> None:
        self.timeout_sec = timeout_sec
        self.max_retries = max_retries
        self.min_pause_sec = min_pause_sec
        self._last_request_started_at: Optional[float] = None
        self.client = httpx.Client(
            headers={"User-Agent": user_agent, "Accept": "*/*"},
            follow_redirects=True,
            timeout=httpx.Timeout(timeout_sec),
            verify=verify_ssl,
        )

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "AcquisitionHttpClient":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        last_error: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            try:
                if self._last_request_started_at is not None:
                    elapsed = time.monotonic() - self._last_request_started_at
                    remaining = self.min_pause_sec - elapsed
                    if remaining > 0:
                        time.sleep(remaining)
                self._last_request_started_at = time.monotonic()
                response = self.client.request(method, url, **kwargs)
                if response.status_code == 429:
                    retry_after = response.headers.get("Retry-After", "")
                    try:
                        delay = max(float(retry_after), self.min_pause_sec)
                    except ValueError:
                        delay = min(30.0, 2.0 ** attempt)
                    if attempt < self.max_retries:
                        time.sleep(delay)
                        continue
                if response.status_code >= 500 and attempt < self.max_retries:
                    time.sleep(min(20.0, 2.0 ** attempt) + random.random())
                    continue
                return response
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_error = exc
                if attempt < self.max_retries:
                    time.sleep(min(20.0, 2.0 ** attempt) + random.random())
                    continue
        if last_error is not None:
            raise RuntimeError("HTTP request failed for {}: {}".format(sanitize_url(url), last_error))
        raise RuntimeError("HTTP request failed for {}".format(sanitize_url(url)))

    def get_json(self, url: str, params: Optional[Mapping[str, Any]] = None, headers: Optional[Mapping[str, str]] = None) -> Any:
        response = self.request("GET", url, params=params, headers=headers)
        response.raise_for_status()
        content_type = response.headers.get("Content-Type", "").lower()
        if "json" not in content_type and not response.content.lstrip().startswith((b"{", b"[")):
            raise ValueError("DOWNLOAD_HTML_NOT_DATA: expected JSON from {}".format(sanitize_url(str(response.url))))
        return response.json()

    def save(
        self,
        url: str,
        destination: Path,
        params: Optional[Mapping[str, Any]] = None,
        headers: Optional[Mapping[str, str]] = None,
    ) -> SavedResponse:
        destination.parent.mkdir(parents=True, exist_ok=True)
        response = self.request("GET", url, params=params, headers=headers)
        response.raise_for_status()
        tmp = destination.with_suffix(destination.suffix + ".tmp")
        tmp.write_bytes(response.content)
        tmp.replace(destination)
        header_payload: Dict[str, Any] = {
            "request_url": sanitize_url(str(response.request.url)),
            "final_url": sanitize_url(str(response.url)),
            "status_code": response.status_code,
            "headers": {
                key: value
                for key, value in response.headers.items()
                if key.lower() not in {"set-cookie", "authorization", "proxy-authorization"}
            },
        }
        headers_path = destination.with_suffix(destination.suffix + ".headers.json")
        atomic_write_json(headers_path, header_payload)
        return SavedResponse(
            path=destination,
            status_code=response.status_code,
            content_type=response.headers.get("Content-Type", ""),
            final_url=sanitize_url(str(response.url)),
            sha256=sha256_file(destination),
            headers_path=headers_path,
        )
