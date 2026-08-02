# CSV and Text Encoding Rules

This project may process source files from many countries and languages. Do not assume that source CSV files are UTF-8, English-only, Korean-only, Japanese-only, or Excel-compatible.

Read `AGENTS.md` and `guidance_index.md` before changing source-standardization or encoding behavior. If an encoding change affects multiple source files, standardized schemas, or a country batch, record the source scope and recovery path in an active ExecPlan.

## Generated Files

Generated CSV files intended to be opened directly in Excel should use `utf-8-sig`.

Generated JSON, Markdown, TOML, and log files should use UTF-8.

Regional station-source Markdown tables and the global
`全球分区国家清单_整合版.md` must be UTF-8 without relying on the console code
page. Validate their exact Unicode filenames, country/ISO3 rows, Markdown links,
and absence of replacement characters before packaging. Delivery validation
must compare the regional table bytes or SHA-256, not text rendered through a
potentially mojibake-prone terminal. Apply the same rule to an archive only when
compression was explicitly requested.

Source and delivery preflights must resolve the exact configured current
Unicode path. Do not pass ad-hoc diagnostic source code containing non-ASCII
filenames through a shell/code page that can replace characters with `?`, and
do not infer one current file from a glob that also selects timestamped
`backup_` siblings. Use a UTF-8 script/resource, an already loaded configured
`Path`, or ASCII Unicode escapes; then verify the exact file and hash.

Do not use system-default encoding implicitly. Always specify encoding explicitly when reading or writing text files.

## Reading Source CSV Files

When reading source CSV files:

1. First check for byte order marks such as UTF-8-SIG.
2. If the data source documents a specific encoding, use that encoding.
3. If encoding is unknown, detect encoding with an existing dependency if available.
4. If detection is uncertain, try a safe fallback list and record the final encoding used.

Recommended fallback list:

- `utf-8-sig`
- `utf-8`
- `gb18030`
- `cp949`
- `cp932`
- `shift_jis`
- `latin1`

Do not add a new encoding-detection dependency without checking existing environment files and the uv dependency policy.

Python's standard `csv` reader defaults to a 131,072-byte field limit. Generated
deduplication component audits may legitimately exceed that when one physical
component retains many source station IDs. Repository validators, row counters,
snapshot tools, and packagers that read trusted generated audit CSVs must set an
explicit bounded larger limit, currently at least 64 MiB, before iteration.
Do not treat the default-limit exception as corrupt data, and do not truncate
the audit field to make a validator pass. Source-facing parsers may retain
stricter limits when they are part of an input-safety boundary.

## QA Recording

Every standardization script should record encoding information in QA JSON:

- `source_file`
- `detected_encoding`
- `encoding_confidence`
- `encoding_used`
- `read_error_count`
- `bad_line_count`

## Text Normalization

Preserve original station names and addresses.

Do not translate, romanize, or overwrite original names unless explicitly requested.

If English, romanized, normalized, or ASCII-only names are needed, add separate columns instead of replacing original values.

Normalize whitespace.

Remove invisible control characters when safe.

Normalize Unicode consistently, preferably NFC.

Keep original source columns available through `source_station_table`, an audit file, or another traceable source reference when practical.
