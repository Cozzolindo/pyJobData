from datetime import datetime, timezone

import pytest

from functions.config import TIMEZONE
from ingestion import extract_remote

pytestmark = pytest.mark.spark

silver_jobs = pytest.importorskip("transformations.silver_jobs")


def make_job(job_id=1, **overrides):
    job = {
        "id": job_id,
        "url": f"https://remotive.com/remote-jobs/{job_id}",
        "title": "  Data Engineer ",
        "company_name": "Acme ",
        "company_logo": "https://remotive.com/job/1/logo",
        "company_logo_url": "https://remotive.com/job/1/logo.png",
        "category": "Data",
        "tags": [" python", "spark "],
        "job_type": "full_time",
        "publication_date": "2026-10-11T20:17:27",
        "candidate_required_location": "Worldwide",
        "salary": "",
        "description": "<p>Build <b>pipelines</b> &amp; models</p>",
    }
    job.update(overrides)
    return job


def ts(day, hour=8):
    return datetime(2026, 10, day, hour, 0, 0, tzinfo=TIMEZONE)


def as_collected(dt):
    # collect() returns naive datetimes in the machine's local timezone, so compare in that zone.
    return dt.astimezone().replace(tzinfo=None)


def write_snapshot(jobs, ingested_at):
    envelope = extract_remote.build_envelope({"job-count": len(jobs), "jobs": jobs}, 200, ingested_at)
    return extract_remote.write_bronze(envelope, ingested_at)


@pytest.fixture(autouse=True)
def isolate_data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("PYJOBDATA_DATA_DIR", str(tmp_path))
    return tmp_path


def read_silver(spark):
    return {row.job_id: row for row in spark.read.format("delta").load(str(silver_jobs.silver_path("jobs"))).collect()}


def test_transform_casts_cleans_and_strips_html(spark):
    write_snapshot([make_job()], ts(21))
    row = silver_jobs.transform(silver_jobs.read_bronze(spark)).collect()[0]

    assert row.source == "remotive"
    assert row.job_id == 1
    assert row.title == "Data Engineer"
    assert row.company_name == "Acme"
    assert row.tags == ["python", "spark"]
    assert row.salary_raw is None
    # Remotive omits the offset; Spark parses it as UTC (session timezone).
    assert row.publication_date == as_collected(datetime(2026, 10, 11, 20, 17, 27, tzinfo=timezone.utc))
    assert row.description_text == "Build pipelines & models"
    assert row.description_html.startswith("<p>")
    assert len(row.record_hash) == 64


def test_transform_keeps_latest_snapshot_per_job(spark):
    write_snapshot([make_job(title="Old title")], ts(20))
    write_snapshot([make_job(title="New title"), make_job(2)], ts(21))
    rows = {r.job_id: r for r in silver_jobs.transform(silver_jobs.read_bronze(spark)).collect()}

    assert len(rows) == 2
    assert rows[1].title == "New title"


def test_read_bronze_filters_by_ingestion_date(spark):
    write_snapshot([make_job(1)], ts(20))
    write_snapshot([make_job(2)], ts(21))

    df = silver_jobs.read_bronze(spark, "2026-10-21")
    assert [r.job_id for r in silver_jobs.transform(df).collect()] == [2]


def test_validate_rejects_null_and_duplicate_ids(spark):
    good = silver_jobs.transform(spark.createDataFrame([], silver_jobs.BRONZE_SCHEMA))
    assert silver_jobs.validate(good) == 0

    columns = ["source", "job_id", "title"]
    with pytest.raises(ValueError, match="null job_id"):
        silver_jobs.validate(spark.createDataFrame([("remotive", None, "x")], "source string, job_id long, title string"))
    with pytest.raises(ValueError, match="null title"):
        silver_jobs.validate(spark.createDataFrame([("remotive", 1, None)], "source string, job_id long, title string"))
    with pytest.raises(ValueError, match="duplicate"):
        silver_jobs.validate(spark.createDataFrame([("remotive", 1, "a"), ("remotive", 1, "b")], columns))


def test_run_is_idempotent(spark):
    write_snapshot([make_job(1), make_job(2)], ts(21))

    silver_jobs.run(spark, "2026-10-21")
    before = read_silver(spark)
    silver_jobs.run(spark, "2026-10-21")
    after = read_silver(spark)

    assert len(after) == 2
    assert before == after


def test_changed_record_updates_values_but_keeps_first_seen(spark):
    write_snapshot([make_job(1), make_job(2)], ts(20))
    silver_jobs.run(spark, "2026-10-20")

    write_snapshot([make_job(1, salary="$100k"), make_job(2)], ts(21))
    silver_jobs.run(spark, "2026-10-21")
    rows = read_silver(spark)

    changed, unchanged = rows[1], rows[2]
    day20, day21 = as_collected(ts(20)), as_collected(ts(21))

    assert changed.salary_raw == "$100k"
    assert (changed.first_seen_at, changed.last_seen_at, changed.last_updated_at) == (day20, day21, day21)

    assert unchanged.salary_raw is None
    assert (unchanged.first_seen_at, unchanged.last_seen_at, unchanged.last_updated_at) == (day20, day21, day20)


def test_older_backfill_does_not_overwrite_newer_values(spark):
    write_snapshot([make_job(1, title="Newer")], ts(21))
    silver_jobs.run(spark, "2026-10-21")

    write_snapshot([make_job(1, title="Older")], ts(19))
    silver_jobs.run(spark, "2026-10-19")
    row = read_silver(spark)[1]

    assert row.title == "Newer"
    assert row.first_seen_at == as_collected(ts(19))
    assert row.last_seen_at == as_collected(ts(21))
