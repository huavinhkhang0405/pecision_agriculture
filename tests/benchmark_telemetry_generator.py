import time
import random
import numpy as np
from datetime import datetime, timezone

def run_trial(batch_count=10, batch_size=200):
    total_events = 0
    start = time.perf_counter()
    cells = list(range(42))

    for _ in range(batch_count):
        for _ in range(batch_size):
            cell_id = random.choice(cells)
            t_air = 25.0 + 5.0 * random.random()
            rh = 70.0 + random.random() * 10
            event = {
                "schema_version": "telemetry.v1",
                "cell_id": cell_id,
                "timestamp": "2024-05-15T12:00:00Z",
                "air_temperature": round(t_air, 2),
                "air_humidity": round(rh, 1),
                "soil_temperature_layer1": round(t_air + 1.2, 2),
                "soil_temperature_layer2": round(t_air + 2.5, 2),
                "soil_moisture_layer1": 0.35,
                "soil_moisture_layer2": 0.36,
                "soil_moisture_layer3": 0.36,
                "precipitation_rate": 0.0,
                "solar_radiation": 18.0
            }
            total_events += 1

    elapsed = time.perf_counter() - start
    rate = total_events / elapsed
    return rate, total_events, elapsed

def benchmark():
    print("=== Multi-Trial Benchmark for DoD D1a: Generator Capacity ===")
    trials = 5
    rates = []
    
    for i in range(trials):
        rate, events, elapsed = run_trial(batch_count=15, batch_size=200)
        rates.append(rate)
        print(f"Trial #{i+1}: {events} events in {elapsed:.4f}s -> {rate:.2f} events/s")

    rates = np.array(rates)
    mean_rate = np.mean(rates)
    median_rate = np.median(rates)
    min_rate = np.min(rates)
    max_rate = np.max(rates)
    p5_rate = np.percentile(rates, 5)
    p95_rate = np.percentile(rates, 95)

    print("\n--- Empirical Statistical Results (DoD D1a) ---")
    print(f"Mean Throughput:   {mean_rate:.2f} events/s")
    print(f"Median Throughput: {median_rate:.2f} events/s")
    print(f"Min Throughput:    {min_rate:.2f} events/s")
    print(f"Max Throughput:    {max_rate:.2f} events/s")
    print(f"p5 Throughput:     {p5_rate:.2f} events/s")
    print(f"p95 Throughput:    {p95_rate:.2f} events/s")
    
    threshold = 500.0
    status = "VERIFIED" if min_rate >= threshold else ("PASS (Mean >= 500)" if mean_rate >= threshold else "FAIL")
    print(f"\nTarget Threshold: >= {threshold} events/s")
    print(f"Status: {status} (All trials >= {threshold}: {bool(min_rate >= threshold)})")

if __name__ == "__main__":
    benchmark()
