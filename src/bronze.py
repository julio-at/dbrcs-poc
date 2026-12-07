"""Tarea 2 (bronze): copia los CSV del volume a tablas Delta, tal cual llegan.

Regla de bronze: no limpiar, no filtrar, no corregir. Si mañana descubrimos un
bug en silver, reprocesamos desde aquí sin volver a pedir datos al origen.
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    args = parser.parse_args()

    # En serverless la sesión ya existe; getOrCreate() solo se conecta a ella.
    spark = SparkSession.builder.getOrCreate()
    landing = f"/Volumes/{args.catalog}/{args.schema}/landing"

    for name in ("cgm_readings", "pump_events"):
        (
            # Sin inferSchema, todas las columnas quedan como STRING. Es a
            # propósito: un valor mal formado entra igual y lo juzga silver.
            spark.read.option("header", True)
            .csv(f"{landing}/{name}.csv")
            # Única columna que agregamos: cuándo entró el dato (auditoría).
            .withColumn("ingested_at", F.current_timestamp())
            # Delta es el formato por defecto, no hace falta .format("delta").
            # overwrite = correrlo dos veces da el mismo resultado. En un caso
            # real sería append incremental con Auto Loader.
            .write.mode("overwrite")
            .saveAsTable(f"{args.catalog}.{args.schema}.bronze_{name}")
        )


if __name__ == "__main__":
    main()
