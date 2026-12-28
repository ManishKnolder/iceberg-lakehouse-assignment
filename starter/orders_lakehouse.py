#!/usr/bin/env python3
"""Build an Iceberg orders table and demonstrate core table operations."""

import glob
import os
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

SPARK_MINOR = "4.1"
SCALA = "2.13"
ICEBERG_VERSION = "1.12.0"
CATALOG = "lakehouse"
NAMESPACE = "shop"
TABLE_NAME = "orders"
TABLE = f"{CATALOG}.{NAMESPACE}.{TABLE_NAME}"


def build_spark() -> SparkSession:
    jar_name = (
        f"org.apache.iceberg_iceberg-spark-runtime-{SPARK_MINOR}_"
        f"{SCALA}-{ICEBERG_VERSION}.jar"
    )
    cached_jars = glob.glob(str(Path.home() / ".ivy2*" / "jars" / jar_name))

    builder = SparkSession.builder.appName("iceberg-orders-assignment").master("local[2]")
    if cached_jars:
        builder = builder.config("spark.jars", cached_jars[0])
    else:
        builder = builder.config(
            "spark.jars.packages",
            f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_MINOR}_"
            f"{SCALA}:{ICEBERG_VERSION}",
        )

    warehouse = os.environ.get(
        "LAKEHOUSE_WAREHOUSE",
        str(Path.home() / "iceberg-demo" / "warehouse"),
    )
    spark = (
        builder.config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def row_count(spark: SparkSession) -> int:
    return spark.sql(f"SELECT count(*) AS n FROM {TABLE}").first()["n"]


def current_snapshot_id(spark: SparkSession) -> int:
    return spark.sql(
        f"SELECT snapshot_id FROM {TABLE}.refs WHERE name = 'main'"
    ).first()["snapshot_id"]


def run(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(
        f"""
        CREATE TABLE {TABLE} (
          order_id BIGINT,
          customer_id STRING,
          status STRING,
          amount DECIMAL(12,2),
          order_ts TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(order_ts))
        TBLPROPERTIES ('format-version' = '2')
        """
    )
    print(f"Created {TABLE}, partitioned by days(order_ts).")

    print("\n1. Initial insert")
    spark.sql(
        f"""
        INSERT INTO {TABLE} VALUES
          (1001, 'C-01', 'PLACED',   125.50, TIMESTAMP '2026-12-01 09:15:00'),
          (1002, 'C-02', 'SHIPPED',   89.99, TIMESTAMP '2026-12-01 10:30:00'),
          (1003, 'C-03', 'PLACED',   240.00, TIMESTAMP '2026-12-02 11:00:00'),
          (1004, 'C-01', 'SHIPPED',   54.75, TIMESTAMP '2026-12-02 14:45:00'),
          (1005, 'C-04', 'PLACED',   310.20, TIMESTAMP '2026-12-03 08:20:00'),
          (1006, 'C-05', 'CANCELLED', 19.95, TIMESTAMP '2026-12-03 16:40:00')
        """
    )
    first_snapshot = current_snapshot_id(spark)
    print(
        f"Inserted 6 orders across 3 days; row count: {row_count(spark)} "
        f"(snapshot {first_snapshot})"
    )

    print("\n2. MERGE ingestion (run twice)")
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW incoming_orders AS
        SELECT * FROM VALUES
          (1002L, 'C-02', 'DELIVERED', 89.99, TIMESTAMP '2026-12-01 10:30:00'),
          (1004L, 'C-01', 'DELIVERED', 54.75, TIMESTAMP '2026-12-02 14:45:00'),
          (1007L, 'C-06', 'PLACED',   145.00, TIMESTAMP '2026-12-04 12:00:00'),
          (1008L, 'C-07', 'PLACED',    72.40, TIMESTAMP '2026-12-04 15:10:00')
        AS batch(order_id, customer_id, status, amount, order_ts)
        """
    )
    merge_sql = f"""
        MERGE INTO {TABLE} AS target
        USING incoming_orders AS source
        ON target.order_id = source.order_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    spark.sql(merge_sql)
    first_merge_snapshot = current_snapshot_id(spark)
    print(
        f"After first MERGE (2 updates, 2 inserts): {row_count(spark)} "
        f"(snapshot {first_merge_snapshot})"
    )
    spark.sql(merge_sql)
    second_merge_snapshot = current_snapshot_id(spark)
    print(
        f"After second MERGE: {row_count(spark)} "
        f"(snapshot {second_merge_snapshot})"
    )

    print("\n3. Time travel")
    first_count = spark.sql(
        f"SELECT count(*) AS n FROM {TABLE} VERSION AS OF {first_snapshot}"
    ).first()["n"]
    print(f"First snapshot ({first_snapshot}) row count: {first_count}")
    print(f"Current row count: {row_count(spark)}")

    print("\n4. Schema evolution")
    spark.sql(f"ALTER TABLE {TABLE} ADD COLUMN payment_method STRING")
    spark.sql(
        f"""
        INSERT INTO {TABLE}
        (order_id, customer_id, status, amount, order_ts, payment_method)
        VALUES
          (1009, 'C-08', 'PLACED', 180.00, TIMESTAMP '2026-12-05 10:00:00', 'CARD')
        """
    )
    schema_snapshot = current_snapshot_id(spark)
    print(f"Inserted the order with payment_method=CARD (snapshot {schema_snapshot})")
    spark.sql(f"SELECT * FROM {TABLE} ORDER BY order_id").show(truncate=False)

    print("\n5. Partition evolution")
    spark.sql(f"ALTER TABLE {TABLE} ADD PARTITION FIELD bucket(4, customer_id)")
    spark.sql(
        f"""
        INSERT INTO {TABLE}
        (order_id, customer_id, status, amount, order_ts, payment_method)
        VALUES
          (1010, 'C-09', 'PLACED', 65.00, TIMESTAMP '2026-12-06 13:30:00', 'WALLET')
        """
    )
    partition_snapshot = current_snapshot_id(spark)
    print(f"Inserted the order using the new partition spec (snapshot {partition_snapshot})")
    spark.sql(
        f"SELECT spec_id, partition FROM {TABLE}.files ORDER BY spec_id, partition"
    ).show(truncate=False)

    print("\n6. Roll back an invalid order")
    good_snapshot = current_snapshot_id(spark)
    spark.sql(
        f"""
        INSERT INTO {TABLE}
        (order_id, customer_id, status, amount, order_ts, payment_method)
        VALUES
          (9999, 'C-BAD', 'INVALID', -999.00, TIMESTAMP '2026-12-07 00:00:00', 'UNKNOWN')
        """
    )
    invalid_snapshot = current_snapshot_id(spark)
    print(
        f"Row count before rollback: {row_count(spark)} "
        f"(invalid-load snapshot {invalid_snapshot})"
    )
    spark.sql(
        f"CALL {CATALOG}.system.rollback_to_snapshot"
        f"('{NAMESPACE}.{TABLE_NAME}', {good_snapshot})"
    )
    rollback_snapshot = current_snapshot_id(spark)
    print(
        f"Row count after rollback: {row_count(spark)} "
        f"(current snapshot {rollback_snapshot}; restored snapshot {good_snapshot})"
    )

    print("\nSnapshots at the end of the run:")
    spark.sql(
        f"""
        SELECT snapshot_id, committed_at, operation,
               summary['added-records'] AS added_records,
               summary['deleted-records'] AS deleted_records,
               summary['total-records'] AS total_records
        FROM {TABLE}.snapshots
        ORDER BY committed_at
        """
    ).show(truncate=False)


def main() -> None:
    spark = build_spark()
    try:
        run(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
