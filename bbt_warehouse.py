"""
============================================================
  Big Bang Theory Data Warehouse — MySQL-style Demo
  Layers:  Bronze  →  Silver  →  Gold
  Engine:  SQLite  (identical SQL syntax to MySQL for DDL,
            DML, and analytics used here)
============================================================
"""

import sqlite3, csv, os, textwrap
from datetime import datetime

DB_PATH   = "/home/claude/bbt_warehouse.db"
CSV_PATH  = "/home/claude/bbt_raw.csv"

# ─── helpers ─────────────────────────────────────────────
def banner(title):
    line = "═" * 64
    print(f"\n{line}\n  {title}\n{line}")

def section(title):
    print(f"\n{'─'*50}\n  {title}\n{'─'*50}")

def show_table(cur, table, limit=20):
    cur.execute(f"PRAGMA table_info({table})")
    cols = [r[1] for r in cur.fetchall()]
    cur.execute(f"SELECT * FROM {table} LIMIT {limit}")
    rows = cur.fetchall()
    col_widths = [max(len(str(c)), max((len(str(r[i])) for r in rows), default=0))
                  for i, c in enumerate(cols)]
    fmt = " | ".join(f"{{:<{w}}}" for w in col_widths)
    sep = "-+-".join("-" * w for w in col_widths)
    print(f"\n  Table: {table}  ({len(rows)} rows)")
    print("  " + fmt.format(*cols))
    print("  " + sep)
    for row in rows:
        print("  " + fmt.format(*[str(v) for v in row]))

def exec_ddl(cur, sql, label=""):
    cur.executescript(sql)
    if label:
        print(f"  ✔  {label}")

# ─── connect ────────────────────────────────────────────
if os.path.exists(DB_PATH):
    os.remove(DB_PATH)
con = sqlite3.connect(DB_PATH)
cur = con.cursor()

# ════════════════════════════════════════════════════════
#  BRONZE LAYER  — raw ingest, nothing transformed
# ════════════════════════════════════════════════════════
banner("BRONZE LAYER — Raw Ingestion from CSV")

exec_ddl(cur, """
-- MySQL equivalent:
-- CREATE DATABASE IF NOT EXISTS bbt_warehouse;
-- USE bbt_warehouse;

CREATE TABLE IF NOT EXISTS bronze_characters_raw (
    id           TEXT,
    full_name    TEXT,
    nick_name    TEXT,
    role         TEXT,
    gender       TEXT,
    iq           TEXT,           -- kept as TEXT; may contain 'N/A'
    occupation   TEXT,
    university   TEXT,
    city         TEXT,
    join_year    TEXT,
    status       TEXT,
    _ingested_at TEXT            -- audit column added at load time
);
""", "bronze_characters_raw table created")

with open(CSV_PATH) as f:
    reader = csv.DictReader(f)
    rows = [(
        r["id"], r["full_name"], r["nick_name"], r["role"],
        r["gender"], r["iq"], r["occupation"], r["university"],
        r["city"], r["join_year"], r["status"],
        datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ) for r in reader]

cur.executemany("""
    INSERT INTO bronze_characters_raw
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
""", rows)
con.commit()
print(f"  ✔  Loaded {len(rows)} raw rows from CSV → bronze_characters_raw")

section("Bronze — Raw Data (as-is from CSV, zero transformation)")
show_table(cur, "bronze_characters_raw")

# ════════════════════════════════════════════════════════
#  SILVER LAYER — cleansed, typed, validated
# ════════════════════════════════════════════════════════
banner("SILVER LAYER — Cleansed & Validated")

exec_ddl(cur, """
CREATE TABLE IF NOT EXISTS silver_characters (
    character_id   INTEGER PRIMARY KEY,
    full_name      TEXT    NOT NULL,
    nick_name      TEXT,
    role           TEXT    CHECK(role IN ('Main','Supporting','Recurring')),
    gender         TEXT    CHECK(gender IN ('Male','Female')),
    iq             INTEGER,           -- NULL where raw value was 'N/A'
    occupation     TEXT,
    university     TEXT,
    city           TEXT,
    join_year      INTEGER,
    is_active      INTEGER,           -- 1 = Active, 0 = Inactive  (boolean)
    _ingested_at   TEXT,
    _transformed_at TEXT
);
""", "silver_characters table created")

cur.execute("""
INSERT INTO silver_characters
SELECT
    CAST(id AS INTEGER),
    TRIM(full_name),
    CASE WHEN TRIM(nick_name) = '' THEN NULL
         ELSE TRIM(nick_name) END,
    TRIM(role),
    TRIM(gender),
    CASE WHEN UPPER(TRIM(iq)) = 'N/A' OR TRIM(iq) = ''
         THEN NULL
         ELSE CAST(iq AS INTEGER) END,
    CASE WHEN TRIM(occupation) = '' THEN NULL
         ELSE TRIM(occupation) END,
    CASE WHEN TRIM(university) = '' THEN NULL
         ELSE TRIM(university) END,
    TRIM(city),
    CAST(join_year AS INTEGER),
    CASE WHEN UPPER(TRIM(status)) = 'ACTIVE' THEN 1 ELSE 0 END,
    _ingested_at,
    DATETIME('now')
FROM bronze_characters_raw;
""")
con.commit()
print("  ✔  Data cleansed: 'N/A' → NULL, types cast, booleans converted")
print("  ✔  Whitespace trimmed on all TEXT columns")
print("  ✔  CHECK constraints enforce domain rules (role, gender)")

section("Silver — Cleansed Data")
show_table(cur, "silver_characters")

# ════════════════════════════════════════════════════════
#  GOLD LAYER — aggregated, business-ready
# ════════════════════════════════════════════════════════
banner("GOLD LAYER — Business-Ready Analytics Tables")

# ── Gold table 1: dim_characters (dimension) ───────────
exec_ddl(cur, """
CREATE TABLE IF NOT EXISTS gold_dim_characters (
    character_id   INTEGER PRIMARY KEY,
    full_name      TEXT,
    nick_name      TEXT,
    display_name   TEXT,     -- preferred label: nick_name if available else first name
    role           TEXT,
    gender         TEXT,
    occupation     TEXT,
    university     TEXT,
    city           TEXT,
    join_year      INTEGER,
    is_active      INTEGER,
    iq_category    TEXT      -- derived: 'Genius' / 'Unknown'
);
""", "gold_dim_characters table created")

cur.execute("""
INSERT INTO gold_dim_characters
SELECT
    character_id,
    full_name,
    nick_name,
    COALESCE(nick_name, SUBSTR(full_name, 1, INSTR(full_name||' ',' ')-1)) AS display_name,
    role,
    gender,
    occupation,
    university,
    city,
    join_year,
    is_active,
    CASE WHEN iq IS NOT NULL THEN 'Genius'
         ELSE 'Unknown' END AS iq_category
FROM silver_characters;
""")
con.commit()
print("  ✔  gold_dim_characters: dimension table with derived display_name & IQ category")

# ── Gold table 2: agg_role_summary ─────────────────────
exec_ddl(cur, """
CREATE TABLE IF NOT EXISTS gold_agg_role_summary (
    role              TEXT PRIMARY KEY,
    total_characters  INTEGER,
    male_count        INTEGER,
    female_count      INTEGER,
    active_count      INTEGER,
    avg_join_year     REAL,
    genius_count      INTEGER
);
""", "gold_agg_role_summary table created")

cur.execute("""
INSERT INTO gold_agg_role_summary
SELECT
    role,
    COUNT(*)                                              AS total_characters,
    SUM(CASE WHEN gender='Male'   THEN 1 ELSE 0 END)     AS male_count,
    SUM(CASE WHEN gender='Female' THEN 1 ELSE 0 END)     AS female_count,
    SUM(is_active)                                        AS active_count,
    ROUND(AVG(join_year), 1)                              AS avg_join_year,
    SUM(CASE WHEN iq_category='Genius' THEN 1 ELSE 0 END) AS genius_count
FROM gold_dim_characters
GROUP BY role;
""")
con.commit()
print("  ✔  gold_agg_role_summary: aggregated KPIs by character role")

# ── Gold table 3: agg_university_impact ────────────────
exec_ddl(cur, """
CREATE TABLE IF NOT EXISTS gold_agg_university_impact (
    university            TEXT PRIMARY KEY,
    character_count       INTEGER,
    main_character_count  INTEGER,
    average_join_year     REAL
);
""", "gold_agg_university_impact table created")

cur.execute("""
INSERT INTO gold_agg_university_impact
SELECT
    COALESCE(university, 'No University') AS university,
    COUNT(*)                               AS character_count,
    SUM(CASE WHEN role='Main' THEN 1 ELSE 0 END) AS main_character_count,
    ROUND(AVG(join_year),1)               AS average_join_year
FROM gold_dim_characters
GROUP BY university
ORDER BY character_count DESC;
""")
con.commit()
print("  ✔  gold_agg_university_impact: university-level character analysis")

section("Gold — Dimension: Characters")
show_table(cur, "gold_dim_characters")

section("Gold — Aggregate: Role Summary (KPIs by Role)")
show_table(cur, "gold_agg_role_summary")

section("Gold — Aggregate: University Impact")
show_table(cur, "gold_agg_university_impact")

# ════════════════════════════════════════════════════════
#  LINEAGE SUMMARY
# ════════════════════════════════════════════════════════
banner("DATA LINEAGE & LAYER SUMMARY")

layers = [
    ("BRONZE", "bronze_characters_raw", "Raw CSV ingest — zero transformation, audit timestamp added"),
    ("SILVER", "silver_characters",     "Typed, cleansed, NULL-safe, CHECK constraints applied"),
    ("GOLD",   "gold_dim_characters",   "Enriched dimension: display_name, IQ category"),
    ("GOLD",   "gold_agg_role_summary", "Aggregated KPIs: count, gender split, actives per role"),
    ("GOLD",   "gold_agg_university_impact", "University-level rollup"),
]

print(f"\n  {'Layer':<8} {'Table':<38} {'Purpose'}")
print(f"  {'─'*6}   {'─'*36}   {'─'*42}")
for layer, table, purpose in layers:
    cur.execute(f"SELECT COUNT(*) FROM {table}")
    n = cur.fetchone()[0]
    print(f"  {layer:<8} {table:<38} {purpose}  [{n} rows]")

print("""
  Flow:
       CSV File
          │
          ▼
    ┌─────────────┐
    │   BRONZE    │  Raw, unmodified, with ingestion timestamp
    └──────┬──────┘
           │  SQL INSERT … SELECT  (type casting, NULL handling)
           ▼
    ┌─────────────┐
    │   SILVER    │  Validated, typed, domain-constrained
    └──────┬──────┘
           │  SQL INSERT … SELECT  (aggregations, derivations)
           ▼
    ┌─────────────┐
    │    GOLD     │  Business-ready: dimensions + aggregates
    └─────────────┘
""")

con.close()
print(f"  Database saved → {DB_PATH}\n")
