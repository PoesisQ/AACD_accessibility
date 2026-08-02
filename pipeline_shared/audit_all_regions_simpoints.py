"""
Comprehensive cross-region SimPoints ADM0 containment audit.

Verifies every SimPoint against its country's actual ADM0 boundary GeoJSON.
Reports discrepancies between recorded QA and actual containment.
"""
from __future__ import annotations

import csv
import json
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from shapely.geometry import Point, shape
from shapely.ops import unary_union
from shapely.prepared import prep

from pipeline_shared.crawler_common import atomic_write_json, timestamp_utc

# All known region groups with SimPoints
REGIONS = [
    "EU",
    "USA_Canada",
    "Southeast_Asia",
    "South_Asia",
    "Sub-Saharan",
    "Southwest_Pacific",
    "Latin_America",
    "MiddleEast_NorthAfrica",
    "Non_EU_European_countries",
    "USSR_Mongolia",
]

REQUIRED_FIELDS = [
    "origin_lon", "origin_lat", "country_code", "origin_index",
]

AUDIT_QA_PATH = REPO_ROOT / "pipeline_shared" / "logs" / "all_regions_simpoints_audit.qa.json"


def load_adm0_boundary(region: str, iso3: str) -> Optional[Tuple[Any, Any]]:
    """Load ADM0 boundary GeoJSON and return (geometry, prepared_geometry)."""
    path = REPO_ROOT / region / iso3 / "MapData" / "Basemap" / f"geoboundaries_gbopen_{iso3.lower()}_adm0.geojson"
    if not path.is_file():
        return None
    try:
        gj = json.loads(path.read_text(encoding="utf-8"))
        features = gj.get("features", [])
        if not features:
            return None
        polys = [shape(f["geometry"]) for f in features]
        polys = [g if g.is_valid else g.buffer(0) for g in polys]
        geom = unary_union(polys)
        return geom, prep(geom)
    except Exception:
        return None


def audit_country(region: str, iso3: str) -> Dict[str, Any]:
    """Audit one country's SimPoints. Returns audit result dict."""
    sim_dir = REPO_ROOT / region / iso3 / "Shared_SimPoints"
    csv_path = sim_dir / f"simpoints_{iso3.lower()}.csv"
    qa_path = sim_dir / f"simpoints_{iso3.lower()}.qa.json"

    result = {
        "region": region,
        "country_code": iso3,
        "csv_exists": csv_path.is_file(),
        "qa_exists": qa_path.is_file(),
        "boundary_exists": False,
        "csv_row_count": 0,
        "qa_row_count": 0,
        "qa_outside_count": -1,
        "actual_inside": 0,
        "actual_outside": 0,
        "outside_coords": [],
        "qa_discrepancy": False,
        "status": "unknown",
    }

    if not csv_path.is_file():
        result["status"] = "no_csv"
        return result

    # Load CSV rows
    try:
        with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            rows = list(reader)
        result["csv_row_count"] = len(rows)
    except Exception as e:
        result["status"] = f"csv_read_error: {e}"
        return result

    # Load QA
    if qa_path.is_file():
        try:
            qa = json.loads(qa_path.read_text(encoding="utf-8"))
            result["qa_row_count"] = qa.get("output_row_count", 0)
            result["qa_outside_count"] = qa.get("points_outside_boundary_count", -1)
            result["qa_status"] = qa.get("status", "?")
            result["sampling_method"] = qa.get("sampling_method", "?")
        except Exception:
            pass

    # Load boundary and check containment
    boundary = load_adm0_boundary(region, iso3)
    if boundary is None:
        result["status"] = "no_boundary"
        return result

    result["boundary_exists"] = True
    geom, prepared = boundary

    inside = 0
    outside = 0
    outside_coords = []

    for row in rows:
        try:
            lon = float(row.get("origin_lon", 0))
            lat = float(row.get("origin_lat", 0))
        except (ValueError, TypeError):
            outside += 1
            continue

        pt = Point(lon, lat)
        if prepared.covers(pt) or prepared.contains(pt) or geom.contains(pt):
            inside += 1
        else:
            outside += 1
            if len(outside_coords) < 20:  # Keep up to 20 examples
                outside_coords.append({"lon": lon, "lat": lat})

    result["actual_inside"] = inside
    result["actual_outside"] = outside

    # Check discrepancy vs QA
    qa_outside = result["qa_outside_count"]
    if qa_outside >= 0 and qa_outside != outside:
        result["qa_discrepancy"] = True

    if outside == 0:
        result["status"] = "clean"
    elif outside <= len(rows) * 0.01:  # <1%
        result["status"] = "minor"
    elif outside <= len(rows) * 0.30:  # <30%
        result["status"] = "warning"
    else:
        result["status"] = "hard_fail"

    return result


def main():
    print("=" * 70)
    print("  Cross-Region SimPoints ADM0 Containment Audit")
    print("=" * 70)
    print()

    all_results: List[Dict[str, Any]] = []
    region_summary: Dict[str, Dict[str, int]] = {}

    for region in REGIONS:
        region_path = REPO_ROOT / region
        if not region_path.is_dir():
            print(f"  {region}: SKIP (directory not found)")
            continue

        countries = sorted(
            d.name for d in region_path.iterdir()
            if d.is_dir() and len(d.name) == 3 and d.name.isupper()
        )
        if not countries:
            continue

        r_total = 0
        r_clean = 0
        r_outside = 0
        r_no_boundary = 0

        for iso3 in countries:
            result = audit_country(region, iso3)
            all_results.append(result)
            r_total += 1

            if result["status"] == "clean":
                r_clean += 1
            elif result["status"] in ("minor", "warning", "hard_fail"):
                r_outside += 1
            elif result["status"] == "no_boundary":
                r_no_boundary += 1

            # Print issues immediately
            if result["status"] not in ("clean", "no_csv", "no_boundary"):
                disc = " QA_DISCREPANCY!" if result["qa_discrepancy"] else ""
                print(f"  {iso3} ({region}): {result['actual_outside']}/{result['csv_row_count']} "
                      f"outside ({result['actual_outside']/max(result['csv_row_count'],1)*100:.1f}%)"
                      f" - {result['status'].upper()}{disc}")

        region_summary[region] = {
            "total": r_total, "clean": r_clean,
            "outside": r_outside, "no_boundary": r_no_boundary,
        }

    # Summary
    print(f"\n{'='*70}")
    print(f"{'Region':<28} {'Total':>6} {'Clean':>6} {'Outside':>8} {'NoBnd':>6}")
    print("-" * 70)
    grand_total = grand_clean = grand_outside = grand_nobnd = 0
    for region in REGIONS:
        rs = region_summary.get(region)
        if not rs:
            continue
        grand_total += rs["total"]
        grand_clean += rs["clean"]
        grand_outside += rs["outside"]
        grand_nobnd += rs["no_boundary"]
        print(f"{region:<28} {rs['total']:>6} {rs['clean']:>6} {rs['outside']:>8} {rs['no_boundary']:>6}")
    print("-" * 70)
    print(f"{'TOTAL':<28} {grand_total:>6} {grand_clean:>6} {grand_outside:>8} {grand_nobnd:>6}")

    # Detailed outside points report
    outside_countries = [r for r in all_results if r["status"] not in ("clean", "no_csv", "no_boundary")]
    if outside_countries:
        print(f"\n{'='*70}")
        print(f"  COUNTRIES WITH OUTSIDE-ADM0 POINTS ({len(outside_countries)} total)")
        print(f"{'='*70}")
        for r in sorted(outside_countries, key=lambda x: -x["actual_outside"]):
            pct = r["actual_outside"] / max(r["csv_row_count"], 1) * 100
            qa_out = r["qa_outside_count"]
            disc = f" [QA said {qa_out}]" if r["qa_discrepancy"] else ""
            print(f"\n  {r['country_code']} ({r['region']}): {r['actual_outside']}/{r['csv_row_count']} "
                  f"({pct:.1f}%) outside{disc}")
            if r["outside_coords"]:
                print(f"    Sample outside points: ", end="")
                for pt in r["outside_coords"][:5]:
                    print(f"({pt['lon']:.4f},{pt['lat']:.4f})", end=" ")
                print()

    # QA discrepancies
    qa_disc = [r for r in all_results if r["qa_discrepancy"]]
    if qa_disc:
        print(f"\n{'='*70}")
        print(f"  QA DISCREPANCIES ({len(qa_disc)}): QA recorded outside count != actual")
        print(f"{'='*70}")
        for r in qa_disc:
            print(f"  {r['country_code']} ({r['region']}): QA={r['qa_outside_count']}, "
                  f"Actual={r['actual_outside']}")

    # Write QA
    summary = {
        "schema_version": "1.0",
        "task_id": f"audit_all_simpoints_{timestamp_utc().replace(':', '-')}",
        "stage": "simpoints_audit",
        "created_at_utc": timestamp_utc(),
        "total_countries": grand_total,
        "clean_countries": grand_clean,
        "countries_with_outside_points": grand_outside,
        "countries_without_boundary": grand_nobnd,
        "total_simpoints": sum(r["csv_row_count"] for r in all_results),
        "total_outside_points": sum(r["actual_outside"] for r in all_results),
        "qa_discrepancies": len(qa_disc),
        "region_summary": region_summary,
    }
    atomic_write_json(AUDIT_QA_PATH, summary)
    print(f"\nAudit QA written to: {AUDIT_QA_PATH}")

    # Exit code
    hard_fails = [r for r in all_results if r["status"] == "hard_fail"]
    return 1 if hard_fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
