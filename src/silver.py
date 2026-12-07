"""Tarea 3 (silver): convierte lo crudo en datos confiables.

Tipa, valida, deduplica y ordena. Sigue habiendo una fila por lectura o evento:
silver limpia, no agrega.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Rango que un CGM puede medir físicamente, en mg/dL. Fuera de esto no es un
# paciente grave: es un error del sensor. No confundir con el rango CLÍNICO
# 70-180 de gold. Aquí preguntamos "¿es un dato real?", allá "¿es saludable?".
SENSOR_MIN, SENSOR_MAX = 40, 400


def clean_cgm(bronze):
    return (
        bronze.select(
            "patient_id",
            "device_id",
            # try_cast devuelve NULL si el valor no convierte. Un cast normal
            # tumbaría el job, porque serverless usa modo ANSI (estricto).
            F.col("reading_ts").try_cast("timestamp").alias("reading_ts"),
            F.col("glucose_mg_dl").try_cast("double").alias("glucose_mg_dl"),
        )
        .where(F.col("patient_id").isNotNull() & F.col("reading_ts").isNotNull())
        # Este filtro también elimina los nulos: en SQL, NULL BETWEEN 40 AND 400
        # da NULL, y where() solo conserva las filas que dan TRUE.
        .where(F.col("glucose_mg_dl").between(SENSOR_MIN, SENSOR_MAX))
        # Un paciente tiene una sola lectura por instante. Deduplicamos DESPUÉS
        # de validar para que una lectura mala no le gane a una buena.
        .dropDuplicates(["patient_id", "reading_ts"])
        # Ordenar al escribir agrupa los datos de un paciente en los mismos
        # archivos, y filtrar por paciente lee menos. Ojo: una tabla no GARANTIZA
        # orden al leer; si lo necesitas, pon ORDER BY en la consulta.
        .orderBy("patient_id", "reading_ts")
    )


def clean_pump(bronze):
    return (
        bronze.select(
            "patient_id",
            F.col("event_ts").try_cast("timestamp").alias("event_ts"),
            "event_type",
            # NULL es válido aquí: una alarma no administra insulina.
            F.col("insulin_units").try_cast("double").alias("insulin_units"),
        )
        .where(F.col("patient_id").isNotNull() & F.col("event_ts").isNotNull())
        # event_type va en la clave: una alarma y un bolus pueden coincidir.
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
