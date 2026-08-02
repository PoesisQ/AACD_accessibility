"""Setup DuckDB with Foursquare Iceberg catalog access."""
import duckdb
from pathlib import Path

# Read token from API.md
api_md = Path(__file__).resolve().parents[1] / "API.md"
content = api_md.read_text(encoding="utf-8")

# Find the Iceberg token (long JWT after "API(Iceberg)2:")
import re
match = re.search(r'API\(Iceberg\)2:\s*\n?\s*(eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]+)', content)
if not match:
    print("ERROR: Could not find Iceberg token in API.md")
    raise SystemExit(1)
token = match.group(1).strip()
print(f"Token found (length {len(token)})")

con = duckdb.connect()

# Step 1: Load httpfs
print("Loading httpfs...")
con.execute("LOAD httpfs")
print("OK")

# Step 2: Create secret
print("Creating Iceberg secret...")
con.execute(f"CREATE SECRET iceberg_secret (TYPE ICEBERG, TOKEN '{token}')")
print("OK")

# Step 3: Attach catalog
print("Attaching Iceberg catalog (this may take a moment)...")
con.execute(
    "ATTACH 'places' AS places ("
    "TYPE iceberg, "
    "SECRET iceberg_secret, "
    "ENDPOINT 'https://catalog.h3-hub.foursquare.com/iceberg'"
    ")"
)
print("OK")

# Step 4: List tables
print("\nAvailable tables:")
result = con.execute(
    "SELECT table_schema, table_name "
    "FROM information_schema.tables "
    "WHERE table_catalog = 'places'"
).fetchall()
for schema, table in result:
    print(f"  {schema}.{table}")
print(f"Total: {len(result)} tables")

# Step 5: Sample query
print("\nSampling places_os (first 3 rows)...")
try:
    sample = con.execute(
        "SELECT * FROM places.datasets.places_os LIMIT 3"
    ).fetchall()
    print(f"Got {len(sample)} rows")
    if sample:
        # Get column names
        cols = con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_catalog = 'places' "
            "AND table_schema = 'datasets' "
            "AND table_name = 'places_os'"
        ).fetchall()
        col_names = [c[0] for c in cols]
        print(f"Columns ({len(col_names)}): {', '.join(col_names[:20])}...")
except Exception as e:
    print(f"Query error: {e}")

print("\nSetup complete.")
