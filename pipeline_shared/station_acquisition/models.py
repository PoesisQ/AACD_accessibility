from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional


class FacilityType(str, Enum):
    PTR = "PTR"
    EV = "EV"
    CNG = "CNG"
    HYD = "HYD"


ALLOWED_ISSUE_CODES = {
    "AUTH_REQUIRED",
    "APPLICATION_PENDING",
    "OPTIONAL_AUTH_MISSING",
    "RATE_LIMITED",
    "CAPTCHA_BLOCK",
    "BLOCKED_LICENSE_OR_AUTH",
    "HTTP_ERROR",
    "TLS_CHAIN_UNVERIFIED",
    "DOWNLOAD_HTML_NOT_DATA",
    "SCHEMA_CHANGED",
    "ZERO_RESULTS",
    "ZERO_RESULTS_CROSS_SOURCE",
    "COUNT_MISMATCH",
    "PAGINATION_LOOP",
    "PAGINATION_GAP",
    "DUPLICATE_SOURCE_ID",
    "MISSING_COORDINATES",
    "INVALID_LAT_LON",
    "OUT_OF_COUNTRY_COORDINATE",
    "STALE_SOURCE",
    "CATEGORY_CONTAMINATION",
    "PARTIAL_NETWORK_ONLY",
    "PARTIAL_SAMPLE_ONLY",
    "QUERY_LIMITED_TOP_N",
    "NONROAD_FACILITY",
    "MARINE_OR_MIXED_USE",
    "DEPOT_OR_TERMINAL",
    "PLANNED_NOT_OPERATIONAL",
    "SOURCE_INVENTORY_CONFLICT",
    "ISLAND_COVERAGE_SKEW",
    "REGIONAL_COVERAGE_SKEW",
    "COVERAGE_LOW",
    "LOW_DATA_QUALITY",
    "LOW_CONFIDENCE_COUNTRY",
    "LICENSE_UNKNOWN",
}


@dataclass
class Issue:
    severity: str
    country_iso3: str
    facility_type: str
    source_id: str
    code: str
    message: str
    evidence: Dict[str, Any] = field(default_factory=dict)
    suggested_action: str = ""
    timestamp: str = ""

    def __post_init__(self) -> None:
        if self.code not in ALLOWED_ISSUE_CODES:
            raise ValueError("Unknown issue code: {}".format(self.code))
        if self.severity not in {"INFO", "WARNING", "ERROR"}:
            raise ValueError("Invalid issue severity: {}".format(self.severity))

    def as_dict(self) -> Dict[str, Any]:
        return {
            "severity": self.severity,
            "country_iso3": self.country_iso3,
            "facility_type": self.facility_type,
            "source_id": self.source_id,
            "code": self.code,
            "message": self.message,
            "evidence": self.evidence,
            "suggested_action": self.suggested_action,
            "timestamp": self.timestamp,
        }


@dataclass
class SourceResult:
    source_id: str
    country_iso3: str
    facility_type: str
    status: str
    source_dir: Path
    record_count_raw: int = 0
    record_count_parsed: int = 0
    accepted_coordinate_rows: int = 0
    address_only_rows: int = 0
    rejected_coordinate_rows: int = 0
    partial_network_only: bool = False
    source_date_unknown: bool = False
    output_files: List[str] = field(default_factory=list)
    issues: List[Issue] = field(default_factory=list)
    manifest: Dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None
