"""Tarea 4 (gold): una fila por paciente y día, lista para un dashboard.

Métrica estrella: time-in-range (TIR), el % de lecturas entre 70 y 180 mg/dL.
Es el estándar clínico para CGM; la meta habitual en adultos es más de 70%.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TARGET_MIN, TARGET_MAX = 70, 180  # rango clínico objetivo, en mg/dL


def build_patient_day(cgm, pump):
    in_range = F.col("glucose_mg_dl").between(TARGET_MIN, TARGET_MAX)

    cgm_daily = (
        # El día se corta en UTC (la zona por defecto en serverless). Con
        # pacientes reales habría que usar la hora local de cada uno.
        cgm.groupBy("patient_id", F.to_date("reading_ts").alias("day")).agg(
            F.round(F.avg("glucose_mg_dl"), 1).alias("avg_glucose_mg_dl"),
            # Truco: el promedio de una columna de 0s y 1s ES la proporción.
            # Como el CGM mide a intervalos fijos, % de lecturas = % de tiempo.
            F.round(100 * F.avg(in_range.cast("int")), 1).alias("time_in_range_pct"),
            # De 288 posibles. Con pocas lecturas, el TIR no es confiable.
            F.count("*").alias("reading_count"),
        )
    )

    pump_daily = pump.groupBy("patient_id", F.to_date("event_ts").alias("day")).agg(
        F.count("*").alias("pump_event_count")
    )

    # Agregamos cada lado ANTES del join. Al revés, cada lectura se repetiría
    # por cada evento del día (288 x 4 filas) y el conteo saldría inflado.
    # "full" conserva los días que solo tienen lecturas o solo tienen eventos.
    return (
        cgm_daily.join(pump_daily, on=["patient_id", "day"], how="full")
        # Sin filas, un conteo es 0. El promedio se queda en NULL: no se midió.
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

    # Deja una muestra en el log del job: útil para enseñarla en vivo.
    spark.table(f"{db}.gold_patient_day").show(10)


if __name__ == "__main__":
    main()
