"""Task 4 (gold): one row per patient and day, ready for a dashboard.

Headline metric: time-in-range (TIR), the % of readings between 70 and 180
mg/dL. It is the clinical standard for CGM; the usual adult goal is above 70%.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TARGET_MIN, TARGET_MAX = 70, 180  # clinical target range, in mg/dL


def build_patient_day(cgm, pump):
    in_range = F.col("glucose_mg_dl").between(TARGET_MIN, TARGET_MAX)

    cgm_daily = (
        # Days are cut in UTC (the serverless default time zone). With real
        # patients we would have to use each one's local time.
        cgm.groupBy("patient_id", F.to_date("reading_ts").alias("day")).agg(
            F.round(F.avg("glucose_mg_dl"), 1).alias("avg_glucose_mg_dl"),
            # Trick: the average of a column of 0s and 1s IS the proportion.
            # A CGM measures at fixed intervals, so % of readings = % of time.
            F.round(100 * F.avg(in_range.cast("int")), 1).alias("time_in_range_pct"),
            # Out of a possible 288. With few readings, TIR is not reliable.
            F.count("*").alias("reading_count"),
        )
    )

    pump_daily = pump.groupBy("patient_id", F.to_date("event_ts").alias("day")).agg(
        F.count("*").alias("pump_event_count")
    )

    # We aggregate each side BEFORE the join. The other way around, each reading
    # would repeat for every event that day (288 x 4 rows), inflating the count.
    # "full" keeps the days that only have readings or only have events.
    return (
        cgm_daily.join(pump_daily, on=["patient_id", "day"], how="full")
        # With no rows, a count is 0. The average stays NULL: nothing was measured.
        .fillna(0, subset=["reading_count", "pump_event_count"])
        .orderBy("patient_id", "day")
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    db = f"{args.catalog}.{args.schema}"

    gold = build_patient_day(
        cgm=spark.table(f"{db}.silver_cgm_readings"),
        pump=spark.table(f"{db}.silver_pump_events"),
    )
    gold.write.mode("overwrite").saveAsTable(f"{db}.gold_patient_day")

    # Leave a sample in the job log: handy to show live.
    spark.table(f"{db}.gold_patient_day").show(10)


if __name__ == "__main__":
    main()
