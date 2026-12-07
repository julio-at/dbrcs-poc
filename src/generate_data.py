"""Task 1: generate synthetic telemetry and drop it as CSV in a UC volume.

It simulates what an external system (the sensor vendor's cloud) would do in
real life: drop raw files in a "landing zone".

There is NO Spark here. It is ~80 thousand rows: numpy and pandas are plenty,
and separating "generate" from "process" shows where the real pipeline starts.

There is no PHI: the IDs are made up, and we generate no names or birth dates
because the pipeline does not need them (data minimization).
"""

import argparse

import numpy as np
import pandas as pd
from faker import Faker

SEED = 42  # same seed = same data = no surprises in the demo
START_DATE = "2026-01-01"  # fixed for the same reason
READINGS_PER_DAY = 288  # a CGM measures every 5 minutes: 24 * 60 / 5

# How much noise we inject. This is exactly what silver has to clean up.
NULL_RATE = 0.02  # the sensor lost signal
OUTLIER_RATE = 0.005  # the sensor failed and reported an impossible value
DUPLICATE_RATE = 0.01  # the device sent the same reading again


def simulate_patient(patient_id, device_id, days, rng):
    """Return (readings, events) for one patient, still WITHOUT noise."""
    start = pd.Timestamp(START_DATE, tz="UTC")
    minutes = np.arange(days * READINGS_PER_DAY) * 5  # minutes since the start

    # A baseline level per patient + a gentle 24-hour wave.
    glucose = rng.uniform(100, 160) + 10 * np.sin(2 * np.pi * minutes / 1440)

    events = []
    for day in range(days):
        # One basal insulin change every midnight.
        events.append((day * 1440, "basal_change", rng.uniform(0.5, 1.5)))

        # Breakfast, lunch and dinner, shifted by up to 45 min.
        for meal_hour in (8, 13, 20):
            meal = day * 1440 + meal_hour * 60 + int(rng.integers(-45, 46))
            events.append((meal, "bolus", rng.uniform(3, 10)))

            # Food raises glucose: it peaks at 60 min and then decays.
            # t * e^(1 - t) is 0 at t=0 and reaches its maximum, 1, at t=1.
            t = np.clip((minutes - meal) / 60, 0, None)
            glucose += rng.uniform(30, 90) * t * np.exp(1 - t)

        # Every now and then the pump gets occluded and raises an alarm.
        if rng.random() < 0.1:
            events.append((day * 1440 + int(rng.integers(1440)), "alarm", None))

    glucose += rng.normal(0, 8, len(minutes))  # normal sensor imprecision

    readings = pd.DataFrame(
        {
            "patient_id": patient_id,
            "device_id": device_id,
            "reading_ts": start + pd.to_timedelta(minutes, unit="min"),
            # A real CGM only reports between 40 and 400 mg/dL.
            "glucose_mg_dl": glucose.clip(40, 400).round(),
        }
    )
    pump = pd.DataFrame(events, columns=["minute", "event_type", "insulin_units"])
    pump.insert(0, "patient_id", patient_id)
    pump.insert(1, "event_ts", start + pd.to_timedelta(pump.pop("minute"), unit="min"))
    pump["insulin_units"] = pump["insulin_units"].astype(float).round(2)
    return readings, pump


def duplicate_and_shuffle(df, rng):
    """Resend some rows and shuffle everything, as if it came over a network."""
    resent = df.sample(frac=DUPLICATE_RATE, random_state=rng)
    return pd.concat([df, resent]).sample(frac=1, random_state=rng)


def add_sensor_noise(readings, rng):
    """Put nulls and impossible values in the glucose column."""
    dice = rng.random(len(readings))  # one dice roll per row decides its fate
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
            patient_id=fake.unique.bothify("PAT-#####"),  # e.g. PAT-10432
            device_id=fake.unique.bothify("CGM-????-####").upper(),
            days=args.days,
            rng=rng,
        )
        all_readings.append(readings)
        all_events.append(events)

    # Order matters: noise first, duplicates second, so that a duplicate is an
    # EXACT copy of the original row (a resend, not another measurement).
    cgm = pd.concat(all_readings, ignore_index=True)
    cgm = duplicate_and_shuffle(add_sensor_noise(cgm, rng), rng)
    pump = duplicate_and_shuffle(pd.concat(all_events, ignore_index=True), rng)

    # A volume looks like a normal folder: pandas writes to it unaware of UC.
    # Fixed names = each run replaces the files instead of piling them up.
    landing = f"/Volumes/{args.catalog}/{args.schema}/landing"
    cgm.to_csv(f"{landing}/cgm_readings.csv", index=False)
    pump.to_csv(f"{landing}/pump_events.csv", index=False)
    print(f"{len(cgm)} CGM readings and {len(pump)} pump events in {landing}")


if __name__ == "__main__":
    main()
