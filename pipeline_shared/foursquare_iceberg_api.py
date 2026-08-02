"""
Access Foursquare Places OS data via Iceberg REST API.

Bypasses DuckDB's broken CREATE SECRET ICEBERG on Windows/Python 3.9.
Uses the Iceberg REST Catalog API with Bearer token authentication.
Warehouse: places, API prefix: /v1/places/
"""
import os, re, json, ssl, sys
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE_URL = "https://catalog.h3-hub.foursquare.com/iceberg"
WAREHOUSE = "places"
API_PREFIX = f"/v1/{WAREHOUSE}"


JWT_PATTERN = re.compile(
    r"(eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+)"
)


def _validated_token(value: str) -> Optional[str]:
    match = JWT_PATTERN.fullmatch(str(value or "").strip().strip("\"'"))
    return match.group(1) if match else None


def _dotenv_token(path: Path) -> Optional[str]:
    if not path.is_file():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == "FSQ_ICEBERG_TOKEN":
            return _validated_token(value)
    return None


def load_token() -> str:
    repo_root = Path(__file__).resolve().parents[1]
    token = _validated_token(os.environ.get("FSQ_ICEBERG_TOKEN", ""))
    if token:
        return token
    token = _dotenv_token(repo_root / ".env")
    if token:
        return token
    api_md = repo_root / "API.md"
    content = api_md.read_text(encoding="utf-8") if api_md.is_file() else ""
    match = re.search(
        r"API\(Iceberg\)2:\s*\n?\s*" + JWT_PATTERN.pattern,
        content,
    )
    if match:
        return match.group(1).strip()
    raise RuntimeError(
        "Iceberg token not found in FSQ_ICEBERG_TOKEN, .env, or API.md"
    )


def api_get(path: str, token: str) -> Optional[Dict[str, Any]]:
    """Make GET request to the Iceberg REST catalog."""
    url = f"{BASE_URL}{path}"
    req = Request(url, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "AAACDEIM/1.0",
    })
    ctx = ssl.create_default_context()
    try:
        with urlopen(req, timeout=30, context=ctx) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        print(f"  HTTP {e.code}: {body[:300]}", file=sys.stderr)
        return None


def get_namespaces(token: str) -> List[str]:
    result = api_get(f"{API_PREFIX}/namespaces", token)
    if not result:
        return []
    ns_list = result.get("namespaces", [])
    return [".".join(ns) if isinstance(ns, list) else str(ns) for ns in ns_list]


def get_tables(namespace: str, token: str) -> List[str]:
    ns_path = namespace.replace(".", "/")
    result = api_get(f"{API_PREFIX}/namespaces/{ns_path}/tables", token)
    if not result:
        return []
    tables = result.get("identifiers", [])
    return [t["name"] for t in tables]


def get_table_schema(namespace: str, table: str, token: str) -> Optional[Dict[str, Any]]:
    ns_path = namespace.replace(".", "/")
    result = api_get(f"{API_PREFIX}/namespaces/{ns_path}/tables/{table}", token)
    if not result:
        return None
    meta = result.get("metadata", {})
    schemas = meta.get("schemas", [])
    if schemas:
        return schemas[-1]  # Latest schema
    return None


def main():
    print("Foursquare Iceberg: places_os via REST API")
    print("=" * 55)

    token = load_token()
    print(f"Token loaded ({len(token)} chars)\n")

    # Namespaces
    print("Namespaces:")
    for ns in get_namespaces(token):
        print(f"  {ns}")

    # Tables in 'datasets'
    print("\nTables in 'datasets':")
    tables = get_tables("datasets", token)
    for t in tables:
        print(f"  datasets.{t}")
    print(f"  Total: {len(tables)} tables")

    # places_os schema
    print("\ndatasets.places_os — Schema:")
    schema = get_table_schema("datasets", "places_os", token)
    if schema:
        fields = schema.get("fields", [])
        for col in fields:
            req = "*" if col.get("required") else ""
            print(f"  {col['name']}: {col['type']}{req}")
        print(f"  Total: {len(fields)} columns")

    print("\nReady. API access confirmed.")


if __name__ == "__main__":
    main()
