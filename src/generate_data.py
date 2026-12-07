"""Tarea 1: genera telemetría sintética y la deja como CSV en un volume de UC.

Simula lo que en la vida real haría un sistema externo (la nube del fabricante
del sensor): dejar archivos crudos en una "landing zone".

Aquí NO hay Spark. Son ~80 mil filas: numpy y pandas sobran, y separar
"generar" de "procesar" deja claro dónde empieza la pipeline de verdad.

No hay PHI: los IDs son inventados y no generamos nombres ni fechas de
nacimiento, porque la pipeline no los necesita (minimización de datos).
"""

import argparse

import numpy as np
import pandas as pd
from faker import Faker

SEED = 42  # misma semilla = mismos datos = sin sorpresas en la demo
START_DATE = "2026-01-01"  # fija por la misma razón
READINGS_PER_DAY = 288  # un CGM mide cada 5 minutos: 24 * 60 / 5

# Cuánto ruido inyectamos. Silver tiene que limpiar exactamente esto.
NULL_RATE = 0.02  # el sensor perdió señal
OUTLIER_RATE = 0.005  # el sensor falló y reportó un valor imposible
DUPLICATE_RATE = 0.01  # el dispositivo reenvió la misma lectura


def simulate_patient(patient_id, device_id, days, rng):
    """Devuelve (lecturas, eventos) de un paciente, todavía SIN ruido."""
    start = pd.Timestamp(START_DATE, tz="UTC")
    minutes = np.arange(days * READINGS_PER_DAY) * 5  # minutos desde el inicio

    # Nivel base propio de cada paciente + una ondulación suave de 24 horas.
    glucose = rng.uniform(100, 160) + 10 * np.sin(2 * np.pi * minutes / 1440)

    events = []
    for day in range(days):
        # Un cambio de insulina basal cada medianoche.
        events.append((day * 1440, "basal_change", rng.uniform(0.5, 1.5)))

        # Desayuno, almuerzo y cena, con hasta 45 min de variación.
        for meal_hour in (8, 13, 20):
            meal = day * 1440 + meal_hour * 60 + int(rng.integers(-45, 46))
            events.append((meal, "bolus", rng.uniform(3, 10)))

            # La comida sube la glucosa: pico a los 60 min y luego decae.
            # t * e^(1 - t) vale 0 en t=0 y alcanza su máximo, 1, en t=1.
            t = np.clip((minutes - meal) / 60, 0, None)
            glucose += rng.uniform(30, 90) * t * np.exp(1 - t)

        # De vez en cuando la bomba se ocluye y lanza una alarma.
        if rng.random() < 0.1:
            events.append((day * 1440 + int(rng.integers(1440)), "alarm", None))

    glucose += rng.normal(0, 8, len(minutes))  # imprecisión normal del sensor

    readings = pd.DataFrame(
        {
            "patient_id": patient_id,
            "device_id": device_id,
            "reading_ts": start + pd.to_timedelta(minutes, unit="min"),
            # Un CGM real solo reporta entre 40 y 400 mg/dL.
            "glucose_mg_dl": glucose.clip(40, 400).round(),
        }
    )
    pump = pd.DataFrame(events, columns=["minute", "event_type", "insulin_units"])
    pump.insert(0, "patient_id", patient_id)
    pump.insert(1, "event_ts", start + pd.to_timedelta(pump.pop("minute"), unit="min"))
    pump["insulin_units"] = pump["insulin_units"].astype(float).round(2)
    return readings, pump


def duplicate_and_shuffle(df, rng):
    """Reenvía algunas filas y desordena todo, como si llegaran por red."""
    resent = df.sample(frac=DUPLICATE_RATE, random_state=rng)
    return pd.concat([df, resent]).sample(frac=1, random_state=rng)


def add_sensor_noise(readings, rng):
    """Mete nulos y valores imposibles en la columna de glucosa."""
    dice = rng.random(len(readings))  # un dado por fila decide su destino
    is_null = dice < NULL_RATE
    is_outlier = (dice >= NULL_RATE) & (dice < NULL_RATE + OUTLIER_RATE)

    readings.loc[is_null, "glucose_mg_dl"] = np.nan
    readings.loc[is_outlier, "glucose_mg_dl"] = rng.choice(
        [-1, 0, 999], size=is_outlier.sum()
    )
    return readings


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--patients", type=int, default=20)
    parser.add_argument("--days", type=int, default=14)
    args = parser.parse_args()

    rng = np.random.default_rng(SEED)
    fake = Faker()
    Faker.seed(SEED)

    all_readings, all_events = [], []
    for _ in range(args.patients):
        readings, events = simulate_patient(
            patient_id=fake.unique.bothify("PAT-#####"),  # p. ej. PAT-10432
            device_id=fake.unique.bothify("CGM-????-####").upper(),
            days=args.days,
            rng=rng,
        )
        all_readings.append(readings)
        all_events.append(events)

    # El orden importa: primero el ruido y después los duplicados, para que un
    # duplicado sea copia EXACTA de la fila original (un reenvío, no otra medida).
    cgm = pd.concat(all_readings, ignore_index=True)
    cgm = duplicate_and_shuffle(add_sensor_noise(cgm, rng), rng)
    pump = duplicate_and_shuffle(pd.concat(all_events, ignore_index=True), rng)

    # Un volume se ve como una carpeta normal: pandas escribe sin saber de UC.
    # Nombres fijos = cada corrida reemplaza los archivos en vez de acumularlos.
    landing = f"/Volumes/{args.catalog}/{args.schema}/landing"
    cgm.to_csv(f"{landing}/cgm_readings.csv", index=False)
    pump.to_csv(f"{landing}/pump_events.csv", index=False)
    print(f"{len(cgm)} lecturas CGM y {len(pump)} eventos de bomba en {landing}")


if __name__ == "__main__":
    main()
