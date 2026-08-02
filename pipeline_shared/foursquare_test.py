"""Minimal Foursquare Iceberg connectivity test."""
import sys, time, re
from pathlib import Path
import duckdb

print("Starting...", flush=True)

# Read token
api_md = Path(__file__).resolve().parents[1] / "API.md"
content = api_md.read_text(encoding="utf-8")
match = re.search(r'API\(Iceberg\)2:\s*\n?\s*(eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+)', content)
token = match.group(1).strip()
print(f"Token loaded ({len(token)} chars)", flush=True)

con = duckdb.connect()

print("Installing httpfs...", flush=True)
con.execute("INSTALL httpfs")
print("Loading httpfs...", flush=True)
con.execute("LOAD httpfs")
print("httpfs OK", flush=True)

print("Creating secret...", flush=True)
con.execute(f"CREATE SECRET iceberg_secret (TYPE ICEBERG, TOKEN '{token}')")
print("Secret OK", flush=True)

print("Testing Foursquare Iceberg ATTACH (30s timeout)...", flush=True)
t0 = time.time()
try:
    import signal
    signal.alarm(30)
except Exception:
    pass
con.execute(
    "ATTACH 'places' AS places ("
    "TYPE iceberg, "
    "SECRET iceberg_secret, "
    "ENDPOINT 'https://catalog.h3-hub.foursquare.com/iceberg'"
    ")"
)
elapsed = time.time() - t0
print(f"ATTACH OK in {elapsed:.1f}s", flush=True)

print("Listing tables...", flush=True)
result = con.execute(
    "SELECT table_schema, table_name "
    "FROM information_schema.tables "
    "WHERE table_catalog = 'places'"
).fetchall()
for schema, table in result:
    print(f"  {schema}.{table}", flush=True)
print(f"Total: {len(result)} tables", flush=True)

print("\nDone.", flush=True)
