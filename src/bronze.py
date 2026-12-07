"""Task 2 (bronze): copy the CSVs from the volume to Delta tables, as they came.

The bronze rule: no cleaning, no filtering, no fixing. If we find a bug in
silver tomorrow, we reprocess from here without asking the source for the data
again.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    # On serverless the session already exists; getOrCreate() just connects to it.
    spark = SparkSession.builder.getOrCreate()
    landing = f"/Volumes/{args.catalog}/{args.schema}/landing"

    for name in ("cgm_readings", "pump_events"):
        (
            # Without inferSchema, every column stays a STRING. That is on
            # purpose: a malformed value still gets in, and silver judges it.
            spark.read.option("header", True)
            .csv(f"{landing}/{name}.csv")
            # The only column we add: when the data came in (auditing).
            .withColumn("ingested_at", F.current_timestamp())
            # Delta is the default format, so .format("delta") is not needed.
            # overwrite = running it twice gives the same result. A real case
            # would be an incremental append with Auto Loader.
            .write.mode("overwrite")
            .saveAsTable(f"{args.catalog}.{args.schema}.bronze_{name}")
        )


if __name__ == "__main__":
    main()
