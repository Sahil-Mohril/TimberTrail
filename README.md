# TimberTrail Logs Analytics

A production-grade log parsing and analytics system that ingests millions of raw
Combined Log Format (Apache / Nginx / AWS ELB) lines, extracts structured columns
with `regexp_extract`, detects bad actors, and writes a partition-pruned Parquet
store queryable by any BI tool.

---

## Architecture

```
Raw .log.gz files
       │
       ▼
┌─────────────────────────────────────────────────────────────────┐
│  pipeline.py (PySpark)                                          │
│                                                                 │
│  Stage 1 — Ingest      spark.read.text()  → raw line RDD       │
│  Stage 2 — Parse       regexp_extract()   → typed columns      │
│  Stage 3 — Enrich      date parts, size buckets, status family  │
│  Stage 4 — Validate    drop nulls, report parse-failure rate    │
│  Stage 5 — Aggregate   per-IP error counts → DDoS detection     │
│  Stage 6 — Write       Parquet partitioned by year/month/day    │
└───────────────────────────────┬─────────────────────────────────┘
                                │
              ┌─────────────────┴──────────────────┐
              ▼                                    ▼
   output/parsed_logs/                  output/ip_error_summary/
   ├── year=2024/                       └── part-00000.parquet
   │   ├── month=01/
   │   │   ├── day=01/part-*.parquet
   │   │   └── day=02/part-*.parquet
   │   └── month=02/...
   └── year=2025/...
              │
              ▼
   dashboard.py (Streamlit)
   ├── KPI cards
   ├── Hourly traffic timeline
   ├── Error pie chart
   ├── Top-10 endpoint bar chart
   ├── Bad-actor / DDoS table
   └── Daily trend line
```

---

## Quick Start

### 1. Install dependencies

```bash
pip install -r requirements.txt
```

Java 8+ is required for PySpark:

```bash
# Ubuntu / Debian
sudo apt-get install openjdk-11-jdk

# macOS (Homebrew)
brew install openjdk@11
```

### 2. Generate sample data

```bash
python generate_logs.py
# → writes data/access_logs.log.gz  (~50,000 lines, ~5 MB compressed)
```

### 3. Run the pipeline

```bash
python pipeline.py
```

Output:
```
============================================================
  Log Analytics Pipeline — PySpark
============================================================
[Stage 1] Reading raw logs from: data/access_logs.log.gz
          Raw line count : 50,000
[Stage 2] Extracting fields with regexp_extract …
[Stage 3] Enriching — adding derived columns …
[Stage 4] Validating — dropping malformed rows …
          Valid rows    : 49,987
          Dropped rows  : 13  (0.03 % parse-failure rate)
[Stage 5] Aggregating error counts per IP …

  ┌── Top suspected bad-actor IPs ──────────────────────────────┐
  | ip_address       | status_code | request_count | ip_total_errors |
  | 45.33.32.156     | 404         | 1,243         | 1,891           |
  | 198.20.69.74     | 500         |   812         | 1,234           |
  ...
  └─────────────────────────────────────────────────────────────┘

[Stage 6] Writing Parquet → output/parsed_logs  (partitioned by year/month/day)
============================================================
  Pipeline complete in 18.3s
============================================================
```

### 4. Launch the dashboard

```bash
streamlit run dashboard.py
# → opens http://localhost:8501
```

---

## Key Technical Decisions

### Why `regexp_extract` instead of Python UDFs?

| Approach | Execution | Serialisation | Speed |
|---|---|---|---|
| Python UDF | Row-by-row in Python process | Pickle each row | Slow (GIL, memory) |
| `regexp_extract` | Vectorised in Catalyst/Tungsten (JVM) | None | **3–10× faster** |
| Pandas UDF (Arrow) | Batch in Python via Arrow | Arrow zero-copy | Medium |

For pure string parsing, SQL built-ins always win. Python UDFs are reserved for
logic that genuinely cannot be expressed in Spark SQL.

### Why Parquet + `partitionBy("year","month","day")`?

- **Column pruning**: a query for `status_code` and `ip_address` reads only
  those two column files — the rest is never touched.
- **Partition pruning**: `WHERE year='2024' AND month='01'` opens only
  `year=2024/month=01/` directories, ignoring everything else.
- **Predicate pushdown**: Parquet row-group min/max statistics let Spark skip
  entire pages inside a file without reading them.
- **Snappy compression**: ~3–5× smaller than raw text; decompression is fast
  (CPU-bound, not I/O-bound).

### Preventing executor OOM during regex over large datasets

1. **Partition sizing**: `spark.sql.files.maxPartitionBytes=128MB` — each task
   handles a bounded slice of data, so GC pressure is predictable.
2. **AQE coalesce**: `spark.sql.adaptive.coalescePartitions=true` merges tiny
   post-shuffle partitions automatically.
3. **Cache once**: `valid_df.cache()` after validation — Stages 5 and 6 both
   read it; without caching, Spark re-parses the raw logs twice.
4. **Skew handling**: `spark.sql.adaptive.skewJoin.enabled=true` splits fat
   partitions at join time so no single executor blocks progress.

---

## Connecting a BI Tool to Parquet

### Apache Superset
```python
# In Superset's DB connection:
# Engine: DuckDB  (reads Parquet natively)
# Connection string:
duckdb:///output/parsed_logs

# Then query:
SELECT * FROM read_parquet('output/parsed_logs/**/*.parquet')
WHERE year = '2024' AND month = '01'
```

### Grafana (via Parquet datasource plugin)
Install the *marcusolsson-parquet-datasource* plugin and point it at the
`output/parsed_logs/` directory.

### Tableau
Use the "Other Files" connector → select any `.parquet` file in the partition
tree. Tableau auto-discovers the schema.

### DuckDB (ad-hoc SQL)
```sql
-- DuckDB reads the entire partitioned tree in milliseconds
SELECT status_code, COUNT(*) AS hits
FROM   read_parquet('output/parsed_logs/**/*.parquet', hive_partitioning=true)
WHERE  year = '2024' AND is_error = true
GROUP  BY 1 ORDER BY 2 DESC;
```

---

## Scaling to Production

| Scale | Change |
|---|---|
| Multi-node cluster | Replace `local[N]` master with `spark://master:7077` or `yarn` |
| Real-time ingestion | Replace `spark.read.text` with `spark.readStream` + Kafka source |
| Delta Lake | Replace `.parquet()` writes with `.delta()` for ACID + time-travel |
| Geo-IP enrichment | Join on `ip_address` with a MaxMind GeoLite2 broadcast variable |
| Schema registry | Add `StructType` schema to `spark.read.schema(...)` for strict mode |

---

## File Structure

```
log-analytics/
├── generate_logs.py     # Synthetic NASA/ELB log generator
├── pipeline.py          # PySpark ETL pipeline (main entry point)
├── dashboard.py         # Streamlit BI dashboard
├── requirements.txt     # Python dependencies
├── README.md
├── data/
│   └── access_logs.log.gz   (generated)
└── output/
    ├── parsed_logs/         (Parquet, partitioned by year/month/day)
    └── ip_error_summary/    (Parquet, bad-actor aggregations)
```
