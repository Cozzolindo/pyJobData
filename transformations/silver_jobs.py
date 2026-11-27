import argparse
import logging

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from functions.config import bronze_path, silver_path
from functions.spark import get_spark

logger = logging.getLogger(__name__)

SOURCE = "remotive"
TABLE = "jobs"

JOB_SCHEMA = T.StructType([
    T.StructField("id", T.LongType()),
    T.StructField("url", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("company_name", T.StringType()),
    T.StructField("company_logo", T.StringType()),
    T.StructField("company_logo_url", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
    T.StructField("job_type", T.StringType()),
    T.StructField("publication_date", T.StringType()),
    T.StructField("candidate_required_location", T.StringType()),
    T.StructField("salary", T.StringType()),
    T.StructField("description", T.StringType()),
])

BRONZE_SCHEMA = T.StructType([
    T.StructField("_metadata", T.StructType([
        T.StructField("source", T.StringType()),
        T.StructField("endpoint", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
        T.StructField("http_status", T.LongType()),
        T.StructField("record_count", T.LongType()),
        T.StructField("payload_hash", T.StringType()),
    ])),
    T.StructField("payload", T.StructType([
        T.StructField("jobs", T.ArrayType(JOB_SCHEMA)),
    ])),
])

KEY_COLUMNS = ["source", "job_id"]

BUSINESS_COLUMNS = [
    "url", "title", "company_name", "company_logo_url", "category", "tags", "job_type",
    "publication_date", "candidate_required_location", "salary_raw", "description_html", "description_text",
]

SILVER_SCHEMA = T.StructType([
    T.StructField("source", T.StringType(), nullable=False),
    T.StructField("job_id", T.LongType(), nullable=False),
    T.StructField("url", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("company_name", T.StringType()),
    T.StructField("company_logo_url", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
    T.StructField("job_type", T.StringType()),
    T.StructField("publication_date", T.TimestampType()),
    T.StructField("candidate_required_location", T.StringType()),
    T.StructField("salary_raw", T.StringType()),
    T.StructField("description_html", T.StringType()),
    T.StructField("description_text", T.StringType()),
    T.StructField("record_hash", T.StringType()),
    T.StructField("first_seen_at", T.TimestampType()),
    T.StructField("last_seen_at", T.TimestampType()),
    T.StructField("last_updated_at", T.TimestampType()),
])

HTML_ENTITIES = {"&nbsp;": " ", "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'"}


def read_bronze(spark, ingestion_date=None):
    root = bronze_path(SOURCE)
    path = root/f"ingestion_date={ingestion_date}" if ingestion_date else root
    return (
        spark.read.schema(BRONZE_SCHEMA)
        .option("multiLine", True)
        .option("basePath", str(root))
        # Skips leftover *.tmp files from an interrupted write.
        .option("pathGlobFilter", "*.json")
        .json(str(path))
    )


def clean_text(col):
    return F.nullif(F.trim(col), F.lit(""))


def html_to_text(col):
    text = F.regexp_replace(col, r"<[^>]+>", " ")
    for entity, char in HTML_ENTITIES.items():
        text = F.regexp_replace(text, entity, char)
    return clean_text(F.regexp_replace(text, r"\s+", " "))


def transform(bronze_df):
    jobs = bronze_df.select(
        F.col("_metadata.source").alias("source"),
        F.col("_metadata.ingested_at").cast("timestamp").alias("ingested_at"),
        F.explode("payload.jobs").alias("job"),
    )

    silver = jobs.select(
        "source",
        F.col("job.id").alias("job_id"),
        clean_text(F.col("job.url")).alias("url"),
        clean_text(F.col("job.title")).alias("title"),
        clean_text(F.col("job.company_name")).alias("company_name"),
        clean_text(F.coalesce(F.col("job.company_logo_url"), F.col("job.company_logo"))).alias("company_logo_url"),
        clean_text(F.col("job.category")).alias("category"),
        F.transform(F.coalesce(F.col("job.tags"), F.array()), lambda t: F.trim(t)).alias("tags"),
        clean_text(F.col("job.job_type")).alias("job_type"),
        F.to_timestamp(F.col("job.publication_date")).alias("publication_date"),
        clean_text(F.col("job.candidate_required_location")).alias("candidate_required_location"),
        clean_text(F.col("job.salary")).alias("salary_raw"),
        F.col("job.description").alias("description_html"),
        html_to_text(F.col("job.description")).alias("description_text"),
        "ingested_at",
    ).withColumn(
        "record_hash", F.sha2(F.to_json(F.struct(*BUSINESS_COLUMNS)), 256)
    )

    # The same posting shows up in every daily snapshot; keep the latest one per batch.
    latest_first = Window.partitionBy(*KEY_COLUMNS).orderBy(F.col("ingested_at").desc())
    return (
        silver.withColumn("_rn", F.row_number().over(latest_first))
        .filter("_rn = 1")
        .drop("_rn")
    )


def validate(df):
    stats = df.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("job_id").isNull().cast("int")).alias("null_job_id"),
        F.sum(F.col("title").isNull().cast("int")).alias("null_title"),
        F.countDistinct(*KEY_COLUMNS).alias("distinct_keys"),
    ).first()

    errors = []
    if stats["null_job_id"]:
        errors.append(f"{stats['null_job_id']} rows with null job_id")
    if stats["null_title"]:
        errors.append(f"{stats['null_title']} rows with null title")
    # countDistinct ignores nulls, so only compare when keys are complete.
    if not stats["null_job_id"] and stats["distinct_keys"] != stats["rows"]:
        errors.append(f"{stats['rows'] - stats['distinct_keys']} duplicate (source, job_id) rows")
    if errors:
        raise ValueError("Silver jobs validation failed: " + "; ".join(errors))
    return stats["rows"]


def upsert_silver(spark, df):
    path = str(silver_path(TABLE))
    DeltaTable.createIfNotExists(spark).location(path).addColumns(SILVER_SCHEMA).execute()
    target = DeltaTable.forPath(spark, path)

    first_seen = "least(t.first_seen_at, s.ingested_at)"
    last_seen = "greatest(t.last_seen_at, s.ingested_at)"
    changed_values = {c: f"s.{c}" for c in BUSINESS_COLUMNS + ["record_hash"]}

    (
        target.alias("t")
        .merge(df.alias("s"), " AND ".join(f"t.{c} = s.{c}" for c in KEY_COLUMNS))
        # Content changed: take the new values, unless this batch is older than what we have.
        .whenMatchedUpdate(
            condition="t.record_hash <> s.record_hash AND s.ingested_at >= t.last_updated_at",
            set={**changed_values, "last_updated_at": "s.ingested_at",
                 "first_seen_at": first_seen, "last_seen_at": last_seen},
        )
        # Same content (or an older backfill): only widen the seen window. No-op on reruns.
        .whenMatchedUpdate(
            condition="s.ingested_at > t.last_seen_at OR s.ingested_at < t.first_seen_at",
            set={"first_seen_at": first_seen, "last_seen_at": last_seen},
        )
        .whenNotMatchedInsert(values={
            **{c: f"s.{c}" for c in KEY_COLUMNS},
            **changed_values,
            "first_seen_at": "s.ingested_at",
            "last_seen_at": "s.ingested_at",
            "last_updated_at": "s.ingested_at",
        })
        .execute()
    )


def run(spark, ingestion_date=None):
    df = transform(read_bronze(spark, ingestion_date)).cache()
    rows = validate(df)
    upsert_silver(spark, df)
    df.unpersist()
    logger.info("Merged %d jobs into %s", rows, silver_path(TABLE))
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description="Build silver.jobs from bronze Remotive snapshots.")
    parser.add_argument("--date", help="ingestion_date partition to process (YYYY-MM-DD); default: all")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    spark = get_spark("silver_jobs")
    try:
        run(spark, args.date)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
