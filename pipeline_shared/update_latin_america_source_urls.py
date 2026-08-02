from __future__ import annotations

import argparse
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TABLE = REPO_ROOT / "Latin_America" / "Sources" / "位置信息及来源1.md"
OCM_LINK = "[Open Charge Map](https://openchargemap.io/)"


def main() -> None:
    parser = argparse.ArgumentParser(description="Add the audited OCM URL to all 33 Latin America EV source cells.")
    parser.add_argument("--table", type=Path, default=DEFAULT_TABLE)
    args = parser.parse_args()
    lines = args.table.read_text(encoding="utf-8-sig").splitlines()
    output: list[str] = []
    country_rows = 0
    changed_rows = 0
    for line in lines:
        if not line.startswith("|") or line.startswith("|---"):
            output.append(line)
            continue
        cells = [cell.strip() for cell in line.split("|")[1:-1]]
        if len(cells) != 7 or cells[2] == "ISO3":
            output.append(line)
            continue
        country_rows += 1
        if OCM_LINK not in cells[4]:
            cells[4] = f"{cells[4]}<br>{OCM_LINK}".strip("<br>") if cells[4] else OCM_LINK
            changed_rows += 1
        output.append("| " + " | ".join(cells) + " |")
    if country_rows != 33:
        raise RuntimeError(f"Expected 33 country rows, found {country_rows}")
    args.table.write_text("\n".join(output) + "\n", encoding="utf-8")
    print({"country_rows": country_rows, "changed_rows": changed_rows, "ocm_url_rows": 33})


if __name__ == "__main__":
    main()
