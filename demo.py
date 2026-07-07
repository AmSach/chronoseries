#!/usr/bin/env python3
"""chronoseries — end-to-end demo.

Generates a synthetic IoT sensor log, writes it as a compact .cs file,
reads back a window, downsamples it, and round-trips to CSV.
"""
import csv
import math
import os
import random
import tempfile

import chronoseries as cs


def synth_csv(path: str, n_rows: int = 5000) -> None:
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "temp_c", "humidity", "status"])
        for i in range(n_rows):
            t = i
            temp = 20.0 + 5.0 * math.sin(i / 200.0) + random.gauss(0, 0.1)
            hum = 50.0 + 0.001 * i + random.gauss(0, 0.5)
            status = "OK" if i % 7 else "WARN"
            w.writerow([t, f"{temp:.3f}", f"{hum:.3f}", status])


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        csv_path = os.path.join(tmp, "sensor.csv")
        cs_path = os.path.join(tmp, "sensor.cs")
        synth_csv(csv_path)
        size_csv = os.path.getsize(csv_path)

        # 1) Ingest
        s = cs.Series.from_csv(csv_path)
        info = s.write(cs_path)
        print("Wrote:", info)

        # 2) Range read (returns a list of dicts)
        rows = cs.read(cs_path, start=100, end=200)
        print(f"Range read: {len(rows)} rows")
        if rows:
            print("First row:", rows[0])
            print("Last  row:", rows[-1])

        # 3) Downsample a column to N buckets
        reader = cs.Reader(cs_path)
        temp_col = reader.column("temp_c")
        buckets = cs.downsample(temp_col, bucket_size=500, reducer="mean")
        print(f"Downsampled temp_c to {len(buckets)} buckets (mean):")
        for i, v in enumerate(buckets):
            print(f"  bucket {i}: {v:.3f}")

        # 4) Round-trip back to CSV
        rt_path = os.path.join(tmp, "roundtrip.csv")
        full = reader.as_dicts()
        with open(rt_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=reader.columns and [c.name for c in reader.columns])
            w.writeheader()
            w.writerows(full)

        size_cs = os.path.getsize(cs_path)
        size_rt = os.path.getsize(rt_path)
        print(f"Original CSV : {size_csv:>8} B")
        print(f"Compact .cs  : {size_cs:>8} B ({100 * size_cs / size_csv:.1f}% of CSV)")
        print(f"Round-trip   : {size_rt:>8} B ({100 * size_rt / size_csv:.1f}% of CSV)")


if __name__ == "__main__":
    main()
