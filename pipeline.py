
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")
import sys
import time
from pathlib import Path
import tempfile, os

parquetOutput = r"C:/tmp/parsed_logs"
aggOutput     = r"C:/tmp/ip_error_summary"

os.makedirs(r"C:/tmp", exist_ok=True)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType

logPath="data/access_logs.log.gz"
parquetOutput="output/parsed_logs"
aggOutput="output/ip_error_summary"
ddosthreshold = 100      
error_codes= (400, 404, 429, 500, 502, 503, 504)
regex = (
    r'^(\S+)'                           #  IP address
    r'\s+\S+\s+\S+'                     #  ident / authuser (ignored)
    r'\s+\[([^\]]+)\]'                  # timestamp
    r'\s+"(\S+)'                        # HTTP 
    r'\s+(\S+)'                         # request URI
    r'\s+(\S+)"'                        #  HTTP version
    r'\s+(\d{3})'                       #  status code
    r'\s+(\S+)'                         #  response bytes
    r'(?:\s+"([^"]*)")?'                #  referrer 
    r'(?:\s+"([^"]*)")?'                #  user-agent 
)

TIMESTAMP_FORMAT = "dd/MMM/yyyy:HH:mm:ss Z"

def build_spark() -> SparkSession:
    
    cores = os.cpu_count() or 2
    return (SparkSession.builder.appName("TIMBERPipeline")
        .master(f"local[{cores}]")
        .config("spark.driver.memory","2g")
        .config("spark.executor.memory","2g")
        .config("spark.executor.memoryOverhead","512m")
        .config("spark.sql.adaptive.enabled","true")
        .config("spark.sql.adaptive.coalescePartitions.enabled","true")
        .config("spark.sql.adaptive.skewJoin.enabled","true")
        .config("spark.sql.shuffle.partitions",str(cores * 4))
        .config("spark.default.parallelism",str(cores * 2))
        .config("spark.sql.files.maxPartitionBytes", "134217728") 
        .config("spark.sql.parquet.compression.codec","snappy")
        .config("spark.sql.parquet.filterPushdown","true")
        .config("spark.sql.parquet.mergeSchema","false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def parse_logs(spark: SparkSession, raw_path: str):
    print(f"\nStage 1 Reading raw logs from: {raw_path}")
    raw_df = spark.read.text(raw_path)
    raw_df.show()
    total_raw = raw_df.count()
    print(f"Raw line count : {total_raw:,}")

    print("Stage 2: Extracting fields with regexp_extract")
    parsed_df = (
        raw_df.withColumn("ip_address",     F.regexp_extract("value", regex, 1))
        .withColumn("raw_timestamp",  F.regexp_extract("value", regex, 2))
        .withColumn("http_method",    F.regexp_extract("value", regex, 3))
        .withColumn("request_uri",    F.regexp_extract("value", regex, 4))
        .withColumn("http_version",   F.regexp_extract("value", regex, 5))
        .withColumn("status_code_str",F.regexp_extract("value", regex, 6))
        .withColumn("response_bytes_str",F.regexp_extract("value", regex, 7))
        .withColumn("referrer",       F.regexp_extract("value", regex, 8))
        .withColumn("user_agent",     F.regexp_extract("value", regex, 9))
        .withColumn("status_code",
                    F.col("status_code_str").cast(IntegerType()))
        .withColumn("response_bytes",
                    F.when(F.col("response_bytes_str") == "-", F.lit(0))
                     .otherwise(F.col("response_bytes_str").cast(LongType())))
        .withColumn("event_timestamp",
                    F.to_timestamp("raw_timestamp", TIMESTAMP_FORMAT))
        .drop("value", "raw_timestamp", "status_code_str", "response_bytes_str")
    )
    return parsed_df, total_raw


def enrich(df):
    print("Stage 3 Enriching — adding derived columns …")
    return (
        df.withColumn("year",F.year("event_timestamp").cast("string"))
        .withColumn("month",F.lpad(F.month("event_timestamp").cast("string"), 2, "0"))
        .withColumn("day",F.lpad(F.dayofmonth("event_timestamp").cast("string"), 2, "0"))
        .withColumn("status_family",
                    F.concat(
                        (F.col("status_code") / 100).cast(IntegerType()).cast("string"),
                        F.lit("xx")))
        .withColumn("is_error",F.col("status_code").isin(*error_codes ))
        .withColumn("size_bucket",F.when(F.col("response_bytes") == 0, "zero")
                     .when(F.col("response_bytes") < 1_024,"< 1 KB")
                     .when(F.col("response_bytes") < 10_240,"1–10 KB")
                     .when(F.col("response_bytes") < 102_400,"10–100 KB")
                     .when(F.col("response_bytes") < 1_048_576,  "100 KB–1 MB")
                     .otherwise("> 1 MB"))
        .withColumn("endpoint_path",
                    F.split("request_uri", r"\?").getItem(0))
        .withColumn("hour_of_day", F.hour("event_timestamp"))
    )


def validate(df, total_raw: int):
    
    print("Stage 4 Validating dropping malformed rows")
    valid_df = df.filter(
        F.col("ip_address").isNotNull() & (F.col("ip_address") != "")
    )
  
    valid_df.cache()

    valid_count = valid_df.count()
    failed      = total_raw - valid_count
    print(f"          Valid rows    : {valid_count:,}")
    print(f"          Dropped rows  : {failed:,}  "
          f"({100 * failed / max(total_raw, 1):.2f} % parse-failure rate)")
    return valid_df


def aggregate_errors(df, output_path: str) -> None:
    print("[Stage 5] Aggregating error counts per IP …")

    error_df = df.filter(F.col("is_error"))

    per_ip_status = (
        error_df
        .groupBy("ip_address", "status_code")
        .agg(
            F.count("*")                      .alias("request_count"),
            F.sum("response_bytes")           .alias("total_bytes"),
            F.min("event_timestamp")          .alias("first_seen"),
            F.max("event_timestamp")          .alias("last_seen"),
            F.countDistinct("endpoint_path")  .alias("distinct_endpoints_hit"),
        )
    )
    from pyspark.sql.window import Window
    ip_window = Window.partitionBy("ip_address")

    flagged_df = (
        per_ip_status
        .withColumn("ip_total_errors",
                    F.sum("request_count").over(ip_window))
        .withColumn("is_suspected_attacker",
                    F.col("ip_total_errors") >= ddosthreshold
                )
        .orderBy(F.col("ip_total_errors").desc(), F.col("status_code"))
    )

    print(f"          Writing IP error summary → {output_path}")
    (
        flagged_df
        .coalesce(1)            
        .write
        .mode("overwrite")
        .parquet(output_path)
    )

    suspected = (
        flagged_df
        .filter(F.col("is_suspected_attacker"))
        .select("ip_address", "status_code", "request_count",
                "ip_total_errors", "first_seen", "last_seen")
        .orderBy(F.col("ip_total_errors").desc())
        .limit(10)
    )
    print("\n  Top suspected bad-actor IPs")
    suspected.show(truncate=False)
    print(" \n")



def write_parquet(df, output_path: str) -> None:

    print(f"[Stage 6] Writing Parquet → {output_path}  (partitioned by year/month/day)")

    column_order = [
        "event_timestamp", "ip_address", "http_method", "endpoint_path",
        "request_uri", "http_version", "status_code", "status_family",
        "is_error", "response_bytes", "size_bucket", "referrer",
        "user_agent", "hour_of_day", "year", "month", "day",
    ]

    (
        df.select(*column_order)
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(output_path)
    )
    print(f"          Done.")


def run_demo_queries(spark: SparkSession, parquet_path: str) -> None:
    print("\n[Queries] Running demo analytics on Parquet store …\n")

    df = spark.read.parquet(parquet_path)
    df.createOrReplaceTempView("logs")

    queries = {
        "HTTP error distribution": """
            SELECT status_code,
                   COUNT(*)                          AS hits,
                   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
            FROM   logs
            WHERE  is_error = true
            GROUP  BY status_code
            ORDER  BY hits DESC
        """,

        "Top 10 endpoints by traffic (GET only)": """
            SELECT endpoint_path,
                   COUNT(*) AS requests,
                   SUM(response_bytes) AS total_bytes
            FROM   logs
            WHERE  http_method = 'GET'
            GROUP  BY endpoint_path
            ORDER  BY requests DESC
            LIMIT  10
        """,

        "Hourly traffic pattern": """
            SELECT hour_of_day,
                   COUNT(*) AS requests,
                   SUM(CASE WHEN is_error THEN 1 ELSE 0 END) AS errors
            FROM   logs
            GROUP  BY hour_of_day
            ORDER  BY hour_of_day
        """,

        "Month-over-month traffic (partition prune demo)": """
            SELECT year, month,
                   COUNT(*) AS total_requests,
                   SUM(CASE WHEN is_error THEN 1 ELSE 0 END) AS total_errors,
                   ROUND(AVG(response_bytes)) AS avg_bytes
            FROM   logs
            GROUP  BY year, month
            ORDER  BY year, month
        """,
    }

    for title, sql in queries.items():
        print(f"  ── {title} {'─' * max(0, 54 - len(title))}")
        spark.sql(sql).show(20, truncate=False)

def main() -> None:
    if not Path(logPath).exists():
        print(f"[ERROR] Raw log file not found: {logPath}")
        print("        Run:  python generate_logs.py")
        sys.exit(1)

    t0    = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(" -- TimberTrail --")

    parsed_df, total_raw = parse_logs(spark, logPath)
    enriched_df          = enrich(parsed_df)
    valid_df             = validate(enriched_df, total_raw)

    aggregate_errors(valid_df, aggOutput)
    write_parquet(valid_df, parquetOutput)
    run_demo_queries(spark, parquetOutput)

    elapsed = time.time() - t0
    print(f"\n{'=' * 60}")
    print(f"  Pipeline complete in {elapsed:.1f}s")
    print(f"  Parquet store : {parquetOutput}/")
    print(f"  Error summary : {aggOutput}/")
    print(f"{'=' * 60}\n")

    spark.stop()


if __name__ == "__main__":
    main()
