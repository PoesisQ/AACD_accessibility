from __future__ import annotations

import csv
import json
import random
import re
import time
from datetime import datetime, timezone
from html import unescape
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence
from urllib.parse import quote, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen


DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}


def timestamp_utc() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def atomic_write_json(path: Path, payload: Dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    snapshot = dict(payload)
    snapshot["updated_at_utc"] = timestamp_utc()
    text = json.dumps(snapshot, ensure_ascii=False, indent=2)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        tmp_path.write_text(text, encoding="utf-8")
    except PermissionError:
        path.write_text(text, encoding="utf-8")
        return
    try:
        tmp_path.replace(path)
    except PermissionError:
        path.write_text(text, encoding="utf-8")
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass


def atomic_write_text(path: Path, text: str, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        tmp_path.write_text(text, encoding=encoding)
    except PermissionError:
        path.write_text(text, encoding=encoding)
        return
    try:
        tmp_path.replace(path)
    except PermissionError:
        path.write_text(text, encoding=encoding)
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass


def normalize_space(text: str) -> str:
    text = unescape(text or "").replace("\xa0", " ").replace("\u3000", " ")
    return re.sub(r"\s+", " ", text).strip()


def html_to_text(html_text: str) -> str:
    text = re.sub(r"(?is)<(script|style)\b.*?>.*?</\1>", " ", html_text)
    text = re.sub(r"(?i)<br\s*/?>", "\n", text)
    text = re.sub(r"(?i)</(p|div|section|article|li|tr|h1|h2|h3|h4|h5|h6|ul|ol|dl|dt|dd)>", "\n", text)
    text = re.sub(r"(?is)<[^>]+>", " ", text)
    text = unescape(text)
    text = text.replace("\r", "\n")
    lines = [normalize_space(line) for line in text.split("\n")]
    return "\n".join(line for line in lines if line)


def extract_hrefs(html_text: str, base_url: str, url_prefix: Optional[str] = None) -> List[str]:
    hrefs = re.findall(r"""href\s*=\s*["']([^"'#]+)["']""", html_text, flags=re.I)
    urls: List[str] = []
    seen = set()
    for href in hrefs:
        absolute = urljoin(base_url, unescape(href.strip()))
        if url_prefix and not absolute.startswith(url_prefix):
            continue
        if absolute not in seen:
            seen.add(absolute)
            urls.append(absolute)
    return urls


def extract_first_match(patterns: Sequence[str], text: str, flags: int = re.I | re.S) -> str:
    for pattern in patterns:
        match = re.search(pattern, text, flags)
        if match:
            return normalize_space(match.group(1))
    return ""


def normalize_url(url: str) -> str:
    split_result = urlsplit(url)
    return urlunsplit(
        (
            split_result.scheme,
            split_result.netloc,
            quote(split_result.path, safe="/%:@-._~!$&'()*+,;="),
            quote(split_result.query, safe="=&%:@-._~!$'()*+,;/?"),
            quote(split_result.fragment, safe="%:@-._~!$&'()*+,;=/?"),
        )
    )


def fetch_text(
    url: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    timeout: int = 30,
    max_retries: int = 4,
    sleep_seconds: float = 0.5,
    encoding: Optional[str] = None,
) -> str:
    merged_headers = dict(DEFAULT_HEADERS)
    if headers:
        merged_headers.update(headers)

    last_error: Optional[Exception] = None
    for attempt in range(1, max_retries + 1):
        try:
            request = Request(normalize_url(url), headers=merged_headers)
            with urlopen(request, timeout=timeout) as response:
                data = response.read()
                if encoding:
                    return data.decode(encoding, errors="replace")

                content_type = response.headers.get_content_charset()
                guessed_encoding = content_type or "utf-8"
                return data.decode(guessed_encoding, errors="replace")
        except Exception as exc:
            last_error = exc
            if attempt == max_retries:
                break
            delay = sleep_seconds + min(8.0, 0.75 * attempt) + random.uniform(0.1, 0.5)
            time.sleep(delay)
    raise RuntimeError(f"request failed after {max_retries} attempts for {url}: {last_error}")


def write_csv(path: Path, fieldnames: Sequence[str], rows: Iterable[Dict[str, object]], encoding: str = "utf-8-sig") -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    row_list = list(rows)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    try:
        with tmp_path.open("w", newline="", encoding=encoding) as handle:
            writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
            writer.writeheader()
            writer.writerows(row_list)
        tmp_path.replace(path)
    except PermissionError:
        with path.open("w", newline="", encoding=encoding) as handle:
            writer = csv.DictWriter(handle, fieldnames=list(fieldnames), extrasaction="ignore")
            writer.writeheader()
            writer.writerows(row_list)
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except PermissionError:
            pass
    return len(row_list)


def append_jsonl(path: Path, records: Iterable[Dict[str, object]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("a", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
            count += 1
    return count


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))
