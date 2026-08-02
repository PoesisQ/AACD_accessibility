"""
Read Foursquare places_os data via Iceberg REST API + pyarrow.

Complete chain: catalog -> table metadata -> file list -> Parquet read.
No DuckDB needed. Works on Windows + Python 3.9.

Steps:
1. GET table metadata -> snapshot ID
2. GET scan manifest list -> manifest files
3. GET manifest content -> data file URLs (S3)
4. Read Parquet files with pyarrow + Bearer auth
"""
import re, json, ssl, io, sys
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.request import Request, urlopen
from urllib.error import HTTPError

import pyarrow.parquet as pq

BASE_URL = "https://catalog.h3-hub.foursquare.com/iceberg"
PREFIX = "/v1/places"
TABLE = ("datasets", "places_os")


def load_token() -> str:
    api_md = Path(__file__).resolve().parents[1] / "API.md"
    content = api_md.read_text(encoding="utf-8")
    m = re.search(
        r'API\(Iceberg\)2:\s*\n?\s*'
        r'(eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+)', content
    )
    if not m: raise RuntimeError("Token not found")
    return m.group(1).strip()


def _get(url: str, token: str) -> Optional[Dict[str, Any]]:
    req = Request(url, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "AAACDEIM/1.0",
    })
    ctx = ssl.create_default_context()
    try:
        with urlopen(req, timeout=30, context=ctx) as r:
            return json.loads(r.read().decode())
    except HTTPError as e:
        body = e.read().decode()[:500]
        print(f"  HTTP {e.code}: {body}", file=sys.stderr)
        return None


def get_table_metadata(token: str) -> dict:
    ns, tbl = TABLE
    return _get(f"{BASE_URL}{PREFIX}/namespaces/{ns}/tables/{tbl}", token)


def get_manifest_files(token: str, snapshot_id: int) -> List[str]:
    """Get manifest file list for a snapshot using the manifests endpoint."""
    ns, tbl = TABLE
    # Try the REST catalog scan endpoint first
    result = _get(
        f"{BASE_URL}{PREFIX}/namespaces/{ns}/tables/{tbl}/manifests"
        f"?snapshot-id={snapshot_id}",
        token,
    )
    if result and "manifests" in result:
        return [m["manifest_path"] for m in result["manifests"]]
    return []


def get_data_files_from_manifest(manifest_url: str, token: str) -> List[str]:
    """Download a manifest file (Avro) and extract data file paths."""
    req = Request(manifest_url, headers={
        "Authorization": f"Bearer {token}",
        "User-Agent": "AAACDEIM/1.0",
    })
    ctx = ssl.create_default_context()
    try:
        with urlopen(req, timeout=30, context=ctx) as r:
            content = r.read()
    except HTTPError as e:
        print(f"  Manifest fetch failed: {e}", file=sys.stderr)
        return []

    # Try to parse as Avro
    try:
        import fastavro
        reader = fastavro.reader(io.BytesIO(content))
        records = list(reader)
        files = []
        for rec in records:
            if "data_file" in rec and isinstance(rec["data_file"], dict):
                fp = rec["data_file"].get("file_path", "")
                if fp:
                    files.append(fp)
            elif "file_path" in rec:
                fp = rec.get("file_path", "")
                if fp:
                    files.append(fp)
        return files
    except ImportError:
        pass

    return []


def read_parquet_sample(file_url: str, token: str, row_limit: int = 5) -> list:
    """Read a few rows from a remote Parquet file with Bearer auth."""
    req = Request(file_url, headers={
        "Authorization": f"Bearer {token}",
        "User-Agent": "AAACDEIM/1.0",
        "Range": f"bytes=0-1048576",  # First 1 MB
    })
    ctx = ssl.create_default_context()
    try:
        with urlopen(req, timeout=30, context=ctx) as r:
            data = r.read()
    except HTTPError as e:
        return [f"HTTP {e.code}"]

    try:
        table = pq.read_table(io.BytesIO(data))
        return table.to_pydict()
    except Exception as e:
        return [f"Parse error: {e}"]


def main():
    print("Foursquare Iceberg — Read places_os Data")
    print("=" * 55)

    token = load_token()
    print(f"Token loaded ({len(token)} chars)\n")

    # Step 1: Table metadata
    print("1. Table metadata...")
    meta = get_table_metadata(token)
    if not meta:
        print("   FAILED"); return 1

    m = meta.get("metadata", {})
    loc = m.get("metadata-location", "")
    snapshots = m.get("snapshots", [])
    print(f"   metadata-location: {loc[:80]}...")
    if snapshots:
        snap = snapshots[-1]  # Latest snapshot
        snap_id = snap["snapshot-id"]
        print(f"   Latest snapshot: {snap_id}")
        print(f"   Sequence: {snap.get('sequence-number', '?')}")
    else:
        print("   No snapshots found"); return 1

    # Step 2: Scan manifests
    print(f"\n2. Getting manifests for snapshot {snap_id}...")
    manifests = get_manifest_files(token, snap_id)
    if manifests:
        print(f"   Got {len(manifests)} manifests")
    else:
        print("   No manifests via REST API, trying snapshot metadata directly...")
        # Fallback: try to read the metadata file itself
        if loc:
            result = _get(loc, token)
            if result:
                print(f"   Metadata JSON keys: {list(result.keys())[:8]}")

    # Step 3: Try the plan API (scan planning)
    ns, tbl = TABLE
    print(f"\n3. Scan plan...")
    plan = _get(
        f"{BASE_URL}{PREFIX}/namespaces/{ns}/tables/{tbl}/plan",
        token,
    )
    if plan:
        tasks = plan.get("tasks", [])
        print(f"   Got {len(tasks)} scan tasks")
        # Show first task
        if tasks:
            t = tasks[0]
            print(f"   First task keys: {list(t.keys())}")
            if "data-file" in str(t).lower() or "file" in str(t).lower():
                for k, v in list(t.items())[:5]:
                    sv = str(v)[:100]
                    print(f"     {k}: {sv}")
    else:
        print("   Plan API returned nothing — trying alternative paths...")
        # Try snapshot-specific plan
        plan2 = _get(
            f"{BASE_URL}{PREFIX}/namespaces/{ns}/tables/{tbl}/plan"
            f"?snapshot-id={snap_id}",
            token,
        )
        if plan2:
            print(f"   Got plan with {len(plan2.get('tasks',[]))} tasks")

    # Step 4: Show snapshot details
    print(f"\n4. Snapshot summary ({snap_id})...")
    summary = snap.get("summary", {})
    if summary:
        for k, v in list(summary.items())[:6]:
            print(f"   {k}: {v}")

    print("\nDone. Metadata access complete.")

    # Findings summary
    print(f"\n{'='*55}")
    print("Next: To read actual data, use the Iceberg REST scan API:")
    print(f"  GET {BASE_URL}{PREFIX}/namespaces/{ns}/tables/{tbl}/plan")
    print("  This returns S3 file URLs + auth tokens for reading Parquet.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
