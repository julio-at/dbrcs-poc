"""Task 3 (silver): turn raw data into trustworthy data.

It types, validates, deduplicates and sorts. There is still one row per reading
or event: silver cleans, it does not aggregate.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# The range a CGM can physically measure, in mg/dL. Anything outside it is not a
# very sick patient: it is a sensor error. Do not confuse it with the CLINICAL
# range 70-180 in gold. Here we ask "is it real data?", there "is it healthy?".
SENSOR_MIN, SENSOR_MAX = 40, 400


def clean_cgm(bronze):
    return (
        bronze.select(
            "patient_id",
            "device_id",
            # try_cast returns NULL if the value does not convert. A plain cast
            # would crash the job, because serverless uses ANSI (strict) mode.
            F.col("reading_ts").try_cast("timestamp").alias("reading_ts"),
            F.col("glucose_mg_dl").try_cast("double").alias("glucose_mg_dl"),
        )
        .where(F.col("patient_id").isNotNull() & F.col("reading_ts").isNotNull())
        # This filter also drops the nulls: in SQL, NULL BETWEEN 40 AND 400 is
        # NULL, and where() only keeps the rows that evaluate to TRUE.
        .where(F.col("glucose_mg_dl").between(SENSOR_MIN, SENSOR_MAX))
        # A patient has a single reading per instant. We deduplicate AFTER
        # validating so that a bad reading cannot win over a good one.
        .dropDuplicates(["patient_id", "reading_ts"])
        # Sorting on write groups a patient's data in the same files, so
        # filtering by patient reads less. Careful: a table does not GUARANTEE
        # order on read; if you need it, put ORDER BY in the query.
        .orderBy("patient_id", "reading_ts")
    )


def clean_pump(bronze):
    return (
        bronze.select(
            "patient_id",
            F.col("event_ts").try_cast("timestamp").alias("event_ts"),
            "event_type",
            # NULL is valid here: an alarm does not deliver insulin.
            F.col("insulin_units").try_cast("double").alias("insulin_units"),
        )
        .where(F.col("patient_id").isNotNull() & F.col("event_ts").isNotNull())
        # event_type is part of the key: an alarm and a bolus can coincide.
        .dropDuplicates(["patient_id", "event_ts", "event_type"])
        .orderBy("patient_id", "event_ts")
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    db = f"{args.catalog}.{args.schema}"

    cgm = clean_cgm(spark.table(f"{db}.bronze_cgm_readings"))
    cgm.write.mode("overwrite").saveAsTable(f"{db}.silver_cgm_readings")

    pump = clean_pump(spark.table(f"{db}.bronze_pump_events"))
    pump.write.mode("overwrite").saveAsTable(f"{db}.silver_pump_events")


if __name__ == "__main__":
    main()
