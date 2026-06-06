import json
import os
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path

from lxml import etree
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType
from py4j.protocol import Py4JJavaError


SCRIPT_DIR = Path(__file__).resolve().parent
DATA_STACK_DIR = SCRIPT_DIR.parent
ENV_FILE = DATA_STACK_DIR / ".env"
DEFAULT_CONTAINER_DATASET_DIR = "/home/iceberg/datasets"
DATASET_PATTERN = re.compile(r"^SELECTIS-BGB-(\d{8})_v3\.xml$")
BRONZE_TABLE = "hms.bronze_db_workit.products_raw"
SILVER_TABLE = "hms.silver_db_workit.products_clean"
BRONZE_DB = "hms.bronze_db_workit"
SILVER_DB = "hms.silver_db_workit"
BRONZE_DB_SQL = """
CREATE DATABASE IF NOT EXISTS hms.bronze_db_workit
LOCATION 's3a://lakehouse/warehouse/bronze_db/workit'
"""
SILVER_DB_SQL = """
CREATE DATABASE IF NOT EXISTS hms.silver_db_workit
LOCATION 's3a://lakehouse/warehouse/silver_db/workit'
"""
RAW_SCHEMA = StructType([
    StructField("date", StringType(), True),
    StructField("catalog_title", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("cpid", StringType(), True),
    StructField("ean", StringType(), True),
    StructField("sku", StringType(), True),
    StructField("selectisid", StringType(), True),
    StructField("site", StringType(), True),
    StructField("product_title", StringType(), True),
    StructField("price", StringType(), True),
    StructField("delivery_price", StringType(), True),
    StructField("path", StringType(), True),
    StructField("availability", StringType(), True),
])


def build_spark_session():
    return SparkSession.builder.appName("workit-dataset-ingestor").getOrCreate()


def load_dotenv_values(env_file):
    if not env_file.exists():
        return {}

    values = {}
    for raw_line in env_file.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip("'\"")

    return values


def resolve_dataset_dir():
    dotenv_values = load_dotenv_values(ENV_FILE)
    dataset_dir = (
        os.environ.get("WORKIT_DATASET")
        or dotenv_values.get("WORKIT_DATASET")
        or DEFAULT_CONTAINER_DATASET_DIR
    )
    return Path(dataset_dir)


def get_matching_files(dataset_dir, start_date=None, end_date=None):
    candidates = []
    for path in dataset_dir.iterdir():
        if not path.is_file():
            continue

        match = DATASET_PATTERN.match(path.name)
        if not match:
            continue

        snapshot_date = datetime.strptime(match.group(1), "%d%m%Y").date()
        if start_date and snapshot_date < start_date:
            continue
        if end_date and snapshot_date > end_date:
            continue

        stat = path.stat()
        candidates.append({
            "path": path,
            "snapshot_date": snapshot_date,
            "snapshot_token": match.group(1),
            "mtime_ns": stat.st_mtime_ns,
            "size": stat.st_size,
        })

    candidates.sort(
        key=lambda item: (
            item["snapshot_date"],
            item["mtime_ns"],
            item["path"].name,
        )
    )
    return candidates


def load_state(state_file):
    if not state_file.exists():
        return {}

    return json.loads(state_file.read_text())


def save_state(state_file, payload):
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(json.dumps(payload, indent=2, sort_keys=True))


def parse_xml_rows(xml_path, snapshot_token):
    tree = etree.parse(str(xml_path))
    rows = []

    for catalog_product in tree.xpath("//CATALOGPRODUCT"):
        catalog_data = {
            "date": snapshot_token,
            "catalog_title": catalog_product.findtext("TITLE"),
            "brand": catalog_product.findtext("BRAND"),
            "cpid": catalog_product.findtext("CPID"),
            "ean": catalog_product.findtext("EAN"),
            "sku": catalog_product.findtext("SKU"),
            "selectisid": catalog_product.findtext("SELECTISID"),
        }

        for product in catalog_product.xpath(".//PRODUCT"):
            product_data = {
                "site": product.findtext("SITE"),
                "product_title": product.findtext("TITLE"),
                "price": product.findtext("PRICE"),
                "delivery_price": product.findtext("DELIVERYPRICE"),
                "path": product.findtext("PATH"),
                "availability": product.findtext("AVAILABILITY"),
            }
            rows.append({**catalog_data, **product_data})

    return rows


def ensure_workit_databases(spark):
    spark.sql(BRONZE_DB_SQL)
    spark.sql(SILVER_DB_SQL)


def drop_namespace_tables(spark, namespace):
    if not spark.catalog.databaseExists(namespace):
        return

    tables = spark.sql(f"SHOW TABLES IN {namespace}").collect()
    for table in tables:
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.{table['tableName']}")


def wait_for_hive_metastore(spark, attempts=20, delay_seconds=3):
    for attempt in range(1, attempts + 1):
        try:
            spark.sql("SHOW NAMESPACES IN hms").collect()
            return
        except Py4JJavaError as exc:
            if attempt == attempts:
                raise

            print(
                f"Hive metastore not ready yet "
                f"(attempt {attempt}/{attempts}): {exc.java_exception}",
                flush=True,
            )
            time.sleep(delay_seconds)


def reset_workit_databases(spark):
    drop_namespace_tables(spark, SILVER_DB)
    drop_namespace_tables(spark, BRONZE_DB)
    spark.sql(f"DROP DATABASE IF EXISTS {SILVER_DB}")
    spark.sql(f"DROP DATABASE IF EXISTS {BRONZE_DB}")
    ensure_workit_databases(spark)


def delete_latest_bronze_snapshot(spark):
    if not spark.catalog.tableExists(BRONZE_TABLE):
        return

    latest_row = spark.sql(f"""
        SELECT date
        FROM {BRONZE_TABLE}
        GROUP BY date
        ORDER BY TO_DATE(date, 'ddMMyyyy') DESC
        LIMIT 1
    """).collect()
    if not latest_row:
        return

    latest_token = latest_row[0]["date"]
    spark.sql(f"DELETE FROM {BRONZE_TABLE} WHERE date = '{latest_token}'")


def delete_latest_silver_snapshot(spark):
    if not spark.catalog.tableExists(SILVER_TABLE):
        return

    latest_row = spark.sql(f"""
        SELECT date
        FROM {SILVER_TABLE}
        GROUP BY date
        ORDER BY date DESC
        LIMIT 1
    """).collect()
    if not latest_row:
        return

    latest_date = latest_row[0]["date"]
    spark.sql(f"DELETE FROM {SILVER_TABLE} WHERE date = DATE('{latest_date}')")


def to_double(col_name):
    return (
        F.when(F.trim(F.col(col_name)) == "", None)
        .otherwise(F.regexp_replace(F.col(col_name), ",", ".").cast("double"))
    )


def build_silver_df(bronze_df):
    silver_df = (
        bronze_df
        .withColumn("date", F.to_date("date", "ddMMyyyy"))
        .withColumn("catalog_title", F.trim(F.col("catalog_title")))
        .withColumn("brand", F.upper(F.trim(F.col("brand"))))
        .withColumn("cpid", F.trim(F.col("cpid")))
        .withColumn("ean", F.trim(F.col("ean")))
        .withColumn("sku", F.trim(F.col("sku")))
        .withColumn("selectisid", F.trim(F.col("selectisid")))
        .withColumn("site", F.upper(F.trim(F.col("site"))))
        .withColumn("product_title", F.trim(F.col("product_title")))
        .withColumn("path", F.trim(F.col("path")))
        .withColumn("availability", F.upper(F.trim(F.col("availability"))))
        .withColumn("price", to_double("price"))
        .withColumn("delivery_price", to_double("delivery_price"))
    )

    silver_df = silver_df.withColumn(
        "availability",
        F.when(
            F.col("availability").isin(
                "EN STOCK",
                "IN STOCK",
                "AVAILABLE",
                "DISPONIBLE",
            ),
            "AVAILABLE",
        ).when(
            F.col("availability").isin(
                "OUT OF STOCK",
                "INDISPONIBLE",
                "NOT AVAILABLE",
            ),
            "UNAVAILABLE",
        ).when(
            F.col("availability").isin("N.C", "NC", ""),
            None,
        ).otherwise(F.col("availability"))
    )

    return silver_df.dropDuplicates(["cpid", "site", "path"])


def append_bronze_rows(spark, rows):
    bronze_df = spark.createDataFrame(rows, schema=RAW_SCHEMA)

    if not spark.catalog.tableExists(BRONZE_TABLE):
        bronze_df.writeTo(BRONZE_TABLE).using("iceberg").createOrReplace()
    else:
        bronze_df.writeTo(BRONZE_TABLE).append()


def refresh_silver_table(spark):
    bronze_df = spark.table(BRONZE_TABLE)
    silver_df = build_silver_df(bronze_df)

    if not spark.catalog.tableExists(SILVER_TABLE):
        silver_df.writeTo(SILVER_TABLE).using("iceberg").createOrReplace()
    else:
        silver_df.writeTo(SILVER_TABLE).overwritePartitions()


def write_snapshot_tables(spark, rows):
    delete_latest_bronze_snapshot(spark)
    delete_latest_silver_snapshot(spark)
    append_bronze_rows(spark, rows)
    refresh_silver_table(spark)


def ingest_latest_dataset(dataset_dir, state_file):
    candidates = get_matching_files(dataset_dir)
    if not candidates:
        print(f"No matching files found in {dataset_dir}")
        return False

    latest = candidates[-1]
    state = load_state(state_file)
    latest_state = {
        "filename": latest["path"].name,
        "mtime_ns": latest["mtime_ns"],
        "size": latest["size"],
        "snapshot_token": latest["snapshot_token"],
    }
    if state == latest_state:
        print(f"No new workit dataset detected. Current file: {latest['path'].name}")
        return False

    rows = parse_xml_rows(latest["path"], latest["snapshot_token"])
    if not rows:
        print(f"Skipping {latest['path'].name}: XML produced no rows")
        save_state(state_file, latest_state)
        return False

    spark = build_spark_session()
    try:
        wait_for_hive_metastore(spark)
        ensure_workit_databases(spark)
        write_snapshot_tables(spark, rows)
    finally:
        spark.stop()

    save_state(state_file, latest_state)
    print(
        f"Processed {latest['path'].name} "
        f"({len(rows)} raw rows, snapshot {latest['snapshot_token']})"
    )
    return True


def rebuild_recent_datasets(dataset_dir, days_back=30, as_of=None):
    today = as_of or date.today()
    start_date = today - timedelta(days=days_back)
    candidates = get_matching_files(
        dataset_dir,
        start_date=start_date,
        end_date=today,
    )
    if not candidates:
        print(
            f"No matching files found in {dataset_dir} "
            f"for {start_date.isoformat()} to {today.isoformat()}"
        )
        return False

    spark = build_spark_session()
    try:
        wait_for_hive_metastore(spark)
        reset_workit_databases(spark)

        total_rows = 0
        for candidate in candidates:
            rows = parse_xml_rows(candidate["path"], candidate["snapshot_token"])
            if not rows:
                print(f"Skipping {candidate['path'].name}: XML produced no rows")
                continue

            append_bronze_rows(spark, rows)
            total_rows += len(rows)

        if not spark.catalog.tableExists(BRONZE_TABLE):
            print("No bronze rows were created from the selected files")
            return False

        refresh_silver_table(spark)
    finally:
        spark.stop()

    print(
        f"Rebuilt Workit bronze/silver from {len(candidates)} file(s) "
        f"between {start_date.isoformat()} and {today.isoformat()} "
        f"({total_rows} raw row(s))"
    )
    return True


def main():
    dataset_dir = resolve_dataset_dir()
    state_file = Path(
        os.environ.get(
            "WORKIT_INGESTOR_STATE_FILE",
            "/home/iceberg/state/workit_ingestor_state.json",
        )
    )
    ingest_latest_dataset(dataset_dir, state_file)


if __name__ == "__main__":
    main()
