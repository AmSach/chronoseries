# chronoseries

A tiny pure-stdlib time-series engine for when you have **500 MB of CSV logs from a sensor, an API, or a device** and just want to chart a slice of it without standing up TimescaleDB, Influx, or DuckDB.

## The problem

You export a 500 MB CSV from a device, an API, or a SCADA system. You don't need SQL, you don't need a daemon, you don't need 200 MB of compiled dependencies. You need to:

- read the first 10 000 rows without loading the whole file,
- pull one column out as a list,
- downsample it for a chart,
- and maybe write it back to something smaller than the original CSV.

That's it. `chronoseries` does that in ~500 lines of pure Python.

## Features

- **Append-only writer** with a binary index for O(log n) time-range reads
- **Columnar storage** for cheap aggregations
- **Automatic codecs** — `delta` on monotonic columns, `RLE` on repetitive columns, `raw` everywhere else
- **Built-in downsamplers** — `mean`, `min`, `max`, `last`, `first`
- **Zero third-party deps** — just the Python stdlib

## On-disk format (one `.cs` file)

```
[header: 64 bytes]
  magic 8B  ("CHRONO\0\0")
  version 2B
  n_columns 2B
  n_rows 8B
  created_at 8B
  flags 4B
  reserved 32B
[column metadata: 64B each]
  name_len 2B
  name     name_len B
  dtype    1B (0=int, 1=float, 2=str)
  codec    1B (0=raw, 1=delta, 2=rle)
  n_bytes  8B
  reserved 16B
[column blocks: raw or codec'd bytes]
[trailer: bucket index]
```

## Install

```bash
git clone https://github.com/AmSach/chronoseries.git
cd chronoseries
```

No dependencies. Python 3.8+.

## Quickstart

```python
import chronoseries as cs

# 1) Ingest a CSV
s = cs.Series.from_csv("sensor.csv")
s.write("sensor.cs")

# 2) Read a window of rows as a list of dicts
rows = cs.read("sensor.cs", start=100, end=200)
print(rows[0])
# {'t': 100, 'temp_c': 22.454, 'humidity': 50.136, 'status': 'OK'}

# 3) Pull one column out and downsample it for a chart
reader = cs.Reader("sensor.cs")
temp = reader.column("temp_c")
buckets = cs.downsample(temp, bucket_size=500, reducer="mean")
```

## CLI

```bash
# Write a CSV to .cs
python -m chronoseries write input.csv output.cs

# Inspect a .cs file
python -m chronoseries info output.cs

# Read a column
python -m chronoseries read output.cs --column temp_c
```

## Demo

```bash
python demo.py
```

Generates a synthetic IoT sensor log, writes it, reads a slice, downsamples a column, and prints the size comparison.

## Tests

```bash
python -m unittest tests.test_chronoseries -v
```

14 tests cover round-trip, codec selection, dtype inference, range reads, downsamplers, edge cases (single row, large dataset, mixed types), and the CLI.

## Why not just use pandas / polars / DuckDB?

You should, for anything serious. This project is for the case where you can't — embedded targets, locked-down CI containers, a single-file CLI you want to drop into a customer's VM, or a teaching aid that shows the whole pipeline. The whole engine fits in one file of stdlib and is short enough to read in a sitting.

## License

MIT
