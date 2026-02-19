"""Synthetic sensor data generator for the IoT pipeline example.

Generates realistic factory sensor readings with configurable
sensor count, regions, and time span. All generation is inline —
no external data files required.
"""

import random
import math
from datetime import datetime, timedelta

import pyarrow as pa


# Sensor profiles — base values and noise ranges per region
REGION_PROFILES = {
    "factory-floor": {"temp_base": 28.0, "temp_noise": 8.0, "humidity_base": 55.0, "pressure_base": 1013.0},
    "cold-storage":  {"temp_base": -2.0, "temp_noise": 3.0, "humidity_base": 80.0, "pressure_base": 1015.0},
    "server-room":   {"temp_base": 22.0, "temp_noise": 4.0, "humidity_base": 40.0, "pressure_base": 1012.0},
    "loading-dock":  {"temp_base": 15.0, "temp_noise": 10.0, "humidity_base": 65.0, "pressure_base": 1010.0},
}


def generate_sensor_batch(
    num_sensors: int = 20,
    rows_per_sensor: int = 100,
    regions: list[str] | None = None,
    start_time: datetime | None = None,
    interval_seconds: int = 60,
    seed: int | None = None,
) -> pa.Table:
    """Generate a batch of sensor readings.

    Parameters
    ----------
    num_sensors : int
        Number of distinct sensors.
    rows_per_sensor : int
        Readings per sensor in this batch.
    regions : list[str] | None
        Regions to distribute sensors across.  Defaults to all profiles.
    start_time : datetime | None
        First reading timestamp.  Defaults to 2026-02-17 00:00 UTC.
    interval_seconds : int
        Seconds between readings per sensor.
    seed : int | None
        Random seed for reproducibility.

    Returns
    -------
    pa.Table
        Arrow table with columns: sensor_id, region, timestamp,
        temperature, humidity, pressure.
    """
    rng = random.Random(seed)

    if regions is None:
        regions = list(REGION_PROFILES.keys())
    if start_time is None:
        start_time = datetime(2026, 2, 17, 0, 0, 0)

    # Assign sensors to regions round-robin
    sensor_regions = {}
    for i in range(num_sensors):
        sid = f"sensor-{i:04d}"
        sensor_regions[sid] = regions[i % len(regions)]

    sensor_ids = []
    region_col = []
    timestamps = []
    temperatures = []
    humidities = []
    pressures = []

    for sid, region in sensor_regions.items():
        profile = REGION_PROFILES.get(region, REGION_PROFILES["factory-floor"])
        for j in range(rows_per_sensor):
            ts = start_time + timedelta(seconds=j * interval_seconds)
            # Simulate diurnal variation
            hour_frac = (ts.hour + ts.minute / 60.0) / 24.0
            diurnal = math.sin(2 * math.pi * hour_frac) * 2.0

            temp = profile["temp_base"] + diurnal + rng.gauss(0, profile["temp_noise"] / 3)
            hum = profile["humidity_base"] + rng.gauss(0, 5.0)
            pres = profile["pressure_base"] + rng.gauss(0, 2.0)

            sensor_ids.append(sid)
            region_col.append(region)
            timestamps.append(ts.isoformat())
            temperatures.append(round(temp, 2))
            humidities.append(round(max(0.0, min(100.0, hum)), 2))
            pressures.append(round(pres, 2))

    return pa.table(
        {
            "sensor_id": sensor_ids,
            "region": region_col,
            "timestamp": timestamps,
            "temperature": temperatures,
            "humidity": humidities,
            "pressure": pressures,
        }
    )
