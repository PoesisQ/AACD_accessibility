from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

import httpx

from pipeline_shared.station_acquisition.io_utils import atomic_write_json, utc_now


REPO_ROOT = Path(__file__).resolve().parents[1]
API_URL = "https://api.e-control.at/charge/1.0/search"
DEFAULT_CREDENTIALS = REPO_ROOT / "EU" / "Sources" / "EU_API.md"
DEFAULT_PLAN = (
    ".agent/plans/active/"
    "2026-07-28_multi-region-open-poi-and-europe-acquisition.md"
)
UUID_RE = re.compile(
    r"^[0-9A-Fa-f]{8}-"
    r"[0-9A-Fa-f]{4}-"
    r"[0-9A-Fa-f]{4}-"
    r"[0-9A-Fa-f]{4}-"
    r"[0-9A-Fa-f]{12}$"
)
HOST_RE = re.compile(
    r"^(?=.{1,253}$)"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+"
    r"[A-Za-z]{2,63}$"
)
ECONTROL_RE = re.compile(r"e[\s_-]*control", re.IGNORECASE)
SECTION_START_RE = re.compile(
    r"^\s*(?:#{1,6}\s+|\d+[.)]\s*).*e[\s_-]*control.*$",
    re.IGNORECASE,
)
NUMBERED_SECTION_RE = re.compile(r"^\s*\d+[.)]\s*\S")
MARKDOWN_HEADING_RE = re.compile(r"^\s*(#{1,6})\s+\S")
EXPLICIT_KEY_RE = re.compile(
    r"^e[\s_-]*control[\s_-]*(?:api[\s_-]*)?(?:key|密钥)"
    r"\s*[:：]\s*(.+?)\s*$",
    re.IGNORECASE,
)
GENERIC_KEY_RE = re.compile(
    r"^(?:api[\s_-]*)?(?:key|密钥)\s*[:：]\s*(.+?)\s*$",
    re.IGNORECASE,
)
EXPLICIT_DOMAIN_RE = re.compile(
    r"^e[\s_-]*control[\s_-]*(?:registered[\s_-]*)?"
    r"(?:domain|domains|域名)\s*[:：]\s*(.+?)\s*$",
    re.IGNORECASE,
)
GENERIC_DOMAIN_RE = re.compile(
    r"^.*?(?:domain|domains|域名).*?"
    r"[:：]\s*(.*?)\s*$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class EControlCredentials:
    api_key: str
    registered_domains: Tuple[str, ...]
    key_line_numbers: Tuple[int, ...]

    @property
    def key_fingerprint(self) -> str:
        return hashlib.sha256(self.api_key.encode("ascii")).hexdigest()[:12]


def clean_wrapped_value(raw: str) -> str:
    value = re.sub(r"\s*<!--.*?-->\s*$", "", str(raw)).strip()
    pairs = {"`": "`", '"': '"', "'": "'", "“": "”", "‘": "’"}
    if len(value) >= 2 and value[0] in pairs and value[-1] == pairs[value[0]]:
        value = value[1:-1].strip()
    value = "".join(
        character
        for character in value
        if unicodedata.category(character) != "Cf"
    )
    return value.strip()


def normalize_host(raw: str) -> str:
    value = clean_wrapped_value(raw)
    value = re.sub(r"^https?://", "", value, flags=re.IGNORECASE)
    value = value.split("/", 1)[0]
    if value.count(":") == 1:
        value = value.split(":", 1)[0]
    return value.strip().lower().rstrip(".")


def _heading_level(line: str) -> int:
    match = MARKDOWN_HEADING_RE.match(line)
    return len(match.group(1)) if match else 0


def _unique(values: Iterable[str]) -> Tuple[str, ...]:
    return tuple(dict.fromkeys(values))


def parse_econtrol_credentials_text(text: str) -> EControlCredentials:
    lines = text.splitlines()
    sections = [
        (index, _heading_level(line))
        for index, line in enumerate(lines)
        if SECTION_START_RE.match(line)
    ]
    if len(sections) > 1:
        raise ValueError(
            "Multiple E-Control sections found at lines {}".format(
                [index + 1 for index, _ in sections]
            )
        )

    in_section = False
    section_heading_level = 0
    key_candidates: List[Tuple[int, str]] = []
    domains: List[str] = []
    domain_list_mode = False

    for index, raw_line in enumerate(lines):
        line_number = index + 1
        stripped = raw_line.strip()
        if sections and index == sections[0][0]:
            in_section = True
            section_heading_level = sections[0][1]
            domain_list_mode = False
            continue
        if in_section and stripped:
            heading_level = _heading_level(stripped)
            if (
                NUMBERED_SECTION_RE.match(stripped)
                or (
                    heading_level
                    and section_heading_level
                    and heading_level <= section_heading_level
                )
            ):
                in_section = False
                domain_list_mode = False

        plain = re.sub(r"^#{1,6}\s*", "", stripped).strip()
        explicit_key = EXPLICIT_KEY_RE.match(plain)
        generic_key = GENERIC_KEY_RE.match(plain) if in_section else None
        key_match = explicit_key or generic_key
        if key_match:
            key_candidates.append(
                (line_number, clean_wrapped_value(key_match.group(1)))
            )
            domain_list_mode = False
            continue

        if in_section:
            bare_candidate = clean_wrapped_value(plain)
            if UUID_RE.fullmatch(bare_candidate):
                key_candidates.append((line_number, bare_candidate))
                domain_list_mode = False
                continue

        explicit_domain = EXPLICIT_DOMAIN_RE.match(plain)
        generic_domain = GENERIC_DOMAIN_RE.match(plain) if in_section else None
        domain_match = explicit_domain or generic_domain
        if domain_match:
            inline_value = domain_match.group(1)
            if inline_value:
                host = normalize_host(inline_value)
                if not HOST_RE.fullmatch(host):
                    raise ValueError(
                        "Invalid E-Control registered domain at line {}".format(
                            line_number
                        )
                    )
                domains.append(host)
                domain_list_mode = False
            else:
                domain_list_mode = True
            continue

        if in_section:
            item = re.sub(r"^(?:[-*+]|\d+[.)])\s*", "", plain)
            host = normalize_host(item)
            if HOST_RE.fullmatch(host):
                domains.append(host)
                continue
        if domain_list_mode:
            item = re.sub(r"^(?:[-*+]|\d+[.)])\s*", "", plain)
            host = normalize_host(item)
            if HOST_RE.fullmatch(host):
                domains.append(host)
                continue
            if stripped:
                domain_list_mode = False

    valid_candidates = [
        (line_number, value)
        for line_number, value in key_candidates
        if UUID_RE.fullmatch(value)
    ]
    if not valid_candidates:
        raise ValueError(
            "No valid E-Control UUID key found; candidate metadata={}".format(
                [
                    {
                        "line": line_number,
                        "length": len(value),
                        "uuid_format": bool(UUID_RE.fullmatch(value)),
                    }
                    for line_number, value in key_candidates
                ]
            )
        )
    unique_keys = {value for _, value in valid_candidates}
    if len(unique_keys) != 1:
        raise ValueError(
            "Multiple different valid E-Control keys found; metadata={}".format(
                [
                    {
                        "line": line_number,
                        "fingerprint": hashlib.sha256(
                            value.encode("ascii")
                        ).hexdigest()[:12],
                    }
                    for line_number, value in valid_candidates
                ]
            )
        )
    unique_domains = _unique(domains)
    if not unique_domains:
        raise ValueError("No registered E-Control domain found")
    return EControlCredentials(
        api_key=next(iter(unique_keys)),
        registered_domains=unique_domains,
        key_line_numbers=tuple(line for line, _ in valid_candidates),
    )


def load_econtrol_credentials(path: Path) -> EControlCredentials:
    return parse_econtrol_credentials_text(path.read_text(encoding="utf-8-sig"))


def referer_candidates(domains: Sequence[str]) -> List[str]:
    output: List[str] = []
    for domain in domains:
        output.extend(
            (
                "https://{}".format(domain),
                "https://{}/".format(domain),
                "http://{}".format(domain),
                "http://{}/".format(domain),
            )
        )
    return list(dict.fromkeys(output))


def safe_response_headers(headers: Mapping[str, str]) -> Dict[str, str]:
    allowed = {
        "content-type",
        "content-length",
        "www-authenticate",
        "location",
        "server",
        "date",
        "retry-after",
    }
    return {
        str(key).lower(): str(value)
        for key, value in headers.items()
        if str(key).lower() in allowed
    }


def sanitize_body(content: bytes, api_key: str) -> Tuple[str, bool]:
    text = content.decode("utf-8", errors="replace").replace(
        api_key, "[REDACTED_ECONTROL_API_KEY]"
    )
    limit = 65536
    return text[:limit], len(text) > limit


def classify_attempts(attempts: Sequence[Mapping[str, Any]]) -> str:
    statuses = [int(attempt["status"]) for attempt in attempts]
    if 200 in statuses:
        return "AUTH_WORKING"
    if 429 in statuses:
        return "RATE_LIMITED"
    if statuses and all(status == 401 for status in statuses):
        return "AUTH_REJECTED_UNRESOLVED"
    if statuses and all(status == 403 for status in statuses):
        return "AUTH_FORBIDDEN"
    if any(status in {301, 302, 307, 308} for status in statuses):
        return "REDIRECT_REQUIRES_REVIEW"
    if 400 in statuses:
        return "REQUEST_SCHEMA_REJECTED_AUTH_MAY_BE_WORKING"
    if len(set(statuses)) > 1:
        return "REFERER_DOMAIN_MISMATCH_OR_POLICY"
    return "HTTP_ERROR"


def _repo_rel(path: Path) -> str:
    return path.resolve().relative_to(REPO_ROOT.resolve()).as_posix()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--credentials", type=Path, default=DEFAULT_CREDENTIALS)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--exec-plan-path", default=DEFAULT_PLAN)
    return parser.parse_args()


def run(args: argparse.Namespace) -> int:
    run_dir = (
        REPO_ROOT / "EU" / "StationAcquisition" / "runs" / args.run_id
    )
    if run_dir.exists():
        raise FileExistsError(run_dir)
    raw_dir = run_dir / "AUT" / "EV" / "aut_econtrol_public" / "raw"
    evidence_path = raw_dir / "auth_probe.json"
    progress_path = run_dir / "acquisition.progress.json"
    qa_path = run_dir / "acquisition.qa.json"
    credentials_path = args.credentials.resolve()
    credentials_path.relative_to(REPO_ROOT.resolve())
    credentials = load_econtrol_credentials(credentials_path)
    referers = referer_candidates(credentials.registered_domains)
    started = time.monotonic()
    progress: Dict[str, Any] = {
        "schema_version": "1.0",
        "task_id": args.run_id,
        "stage": "station_source_auth_probe",
        "country_code": "AUT",
        "region_group": "EU",
        "station_type": "EV",
        "status": "running",
        "started_at_utc": utc_now(),
        "updated_at_utc": utc_now(),
        "input_files": [_repo_rel(credentials_path)],
        "output_files": [],
        "total_items": len(referers),
        "processed_items": 0,
        "success_count": 0,
        "failure_count": 0,
        "skipped_count": 0,
        "last_processed_id": "",
        "elapsed_sec": 0.0,
        "rate_per_min": 0.0,
        "estimated_remaining_sec": None,
        "checkpoint_files": [],
        "errors_tail": [],
        "message": "E-Control public API authentication probe started.",
        "exec_plan_path": args.exec_plan_path,
    }
    atomic_write_json(progress_path, progress)
    attempts: List[Dict[str, Any]] = []
    try:
        if not args.dry_run:
            with httpx.Client(
                follow_redirects=False,
                timeout=60,
                headers={
                    "Accept": "application/json, */*",
                    "User-Agent": "AAACDEIM-EControl-Probe/1.0",
                },
            ) as client:
                for referer in referers:
                    requested_at = utc_now()
                    response = client.get(
                        API_URL,
                        params={"latitude": 48, "longitude": 16},
                        headers={
                            "Apikey": credentials.api_key,
                            "Referer": referer,
                        },
                    )
                    sanitized_body, body_truncated = sanitize_body(
                        response.content, credentials.api_key
                    )
                    attempts.append(
                        {
                            "referer": referer,
                            "requested_at_utc": requested_at,
                            "status": response.status_code,
                            "final_url": str(response.url),
                            "headers": safe_response_headers(response.headers),
                            "body_bytes": len(response.content),
                            "body_sha256": hashlib.sha256(
                                response.content
                            ).hexdigest(),
                            "body_text_sanitized": sanitized_body,
                            "body_truncated": body_truncated,
                        }
                    )
                    progress["processed_items"] += 1
                    progress["success_count"] += int(
                        response.status_code == 200
                    )
                    progress["failure_count"] += int(
                        response.status_code != 200
                    )
                    progress["last_processed_id"] = referer
                    progress["updated_at_utc"] = utc_now()
                    progress["elapsed_sec"] = round(
                        time.monotonic() - started, 3
                    )
                    progress["message"] = (
                        "E-Control probe processed one registered Referer."
                    )
                    atomic_write_json(progress_path, progress)
                    if response.status_code in {200, 429}:
                        break
        classification = (
            "DRY_RUN"
            if args.dry_run
            else classify_attempts(attempts)
        )
        evidence = {
            "schema_version": "1.0",
            "source_id": "aut_econtrol_public",
            "country_code": "AUT",
            "station_type": "EV",
            "checked_at_utc": utc_now(),
            "endpoint": API_URL,
            "dry_run": bool(args.dry_run),
            "key_length": len(credentials.api_key),
            "key_uuid_format": bool(
                UUID_RE.fullmatch(credentials.api_key)
            ),
            "key_fingerprint": credentials.key_fingerprint,
            "key_line_numbers": list(credentials.key_line_numbers),
            "registered_domains": list(credentials.registered_domains),
            "planned_referers": referers,
            "attempts": attempts,
            "classification": classification,
            "secret_redaction": {
                "raw_key_persisted": False,
                "request_headers_persisted": False,
                "response_body_exact_key_redacted": True,
            },
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(evidence_path, evidence)
        warning = int(
            classification
            not in {"AUTH_WORKING", "DRY_RUN"}
        )
        qa = {
            "schema_version": "1.0",
            "task_id": args.run_id,
            "stage": "station_source_auth_probe",
            "country_code": "AUT",
            "region_group": "EU",
            "station_type": "EV",
            "created_at_utc": utc_now(),
            "input_files": [_repo_rel(credentials_path)],
            "output_files": [_repo_rel(evidence_path)],
            "input_row_count": len(referers),
            "output_row_count": len(attempts),
            "required_columns_present": True,
            "missing_required_columns": [],
            "invalid_coordinate_count": 0,
            "duplicate_count": 0,
            "warning_count": warning,
            "error_count": 0,
            "classification": classification,
            "key_length": len(credentials.api_key),
            "key_uuid_format": True,
            "key_fingerprint": credentials.key_fingerprint,
            "registered_domain_count": len(
                credentials.registered_domains
            ),
            "request_count": len(attempts),
            "exec_plan_path": args.exec_plan_path,
        }
        atomic_write_json(qa_path, qa)
        elapsed = max(time.monotonic() - started, 0.001)
        progress.update(
            {
                "status": "completed",
                "updated_at_utc": utc_now(),
                "output_files": [
                    _repo_rel(evidence_path),
                    _repo_rel(qa_path),
                ],
                "elapsed_sec": round(elapsed, 3),
                "rate_per_min": round(
                    progress["processed_items"] / elapsed * 60, 3
                ),
                "estimated_remaining_sec": 0,
                "message": (
                    "E-Control dry-run completed."
                    if args.dry_run
                    else "E-Control authentication probe completed as {}.".format(
                        classification
                    )
                ),
            }
        )
        if args.dry_run:
            progress["skipped_count"] = len(referers)
        atomic_write_json(progress_path, progress)
        print(
            json.dumps(
                {
                    "run_id": args.run_id,
                    "classification": classification,
                    "key_length": len(credentials.api_key),
                    "key_uuid_format": True,
                    "key_fingerprint": credentials.key_fingerprint,
                    "registered_domains": list(
                        credentials.registered_domains
                    ),
                    "planned_referer_count": len(referers),
                    "request_count": len(attempts),
                    "evidence_path": _repo_rel(evidence_path),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    except Exception as exc:
        progress.update(
            {
                "status": "failed",
                "updated_at_utc": utc_now(),
                "failure_count": progress["failure_count"] + 1,
                "errors_tail": [
                    {
                        "error": "{}: {}".format(
                            type(exc).__name__, str(exc)[:1000]
                        )
                    }
                ],
                "message": "E-Control authentication probe failed.",
            }
        )
        atomic_write_json(progress_path, progress)
        raise


def main() -> int:
    return run(parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
