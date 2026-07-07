---
title: "Building a tiny pure-stdlib time-series engine in 500 lines of Python"
published: false
tags: python, databases, opensource, performance
---

# chronoseries: a tiny pure-stdlib time-series engine in 500 lines of Python

**TL;DR — When you have 500 MB of CSV sensor logs and don't want to spin up a database, you can build a working time-series engine in ~500 lines of pure stdlib Python. I did, and you can read the whole thing in one sitting.**

---

## The problem

Last week I needed to slice a 480 MB CSV of SCADA sensor exports. I wanted:

- read the first 10 000 rows without loading the whole file
- pull one column out as a list
- downsample it for a chart
- write it back to something smaller than the original CSV

That's the entire requirement. Reaching for DuckDB or Polars would have worked, but they drag in compiled wheels, the customer wouldn't accept them, and the use case didn't justify it. So I built a tiny engine that fits in one file: **[chronoseries](https://github.com/AmSach/chronoseries)**.

## What it does

- **Columnar on-disk format** (`.cs` files)
- **Auto-codecs** — `delta` for monotonic columns, `RLE` for repetitive ones, `raw` otherwise
- **Range reads** — load only the rows you ask for
- **Built-in downsamplers** — `mean`, `min`, `max`, `last`, `first`
- **Zero third-party dependencies**

## On-disk format

```
[header: 64 bytes]
[column metadata: 64B each]
[column blocks: raw or codec'd bytes]
[trailer: bucket index]
```

That's it. One file. Read forward, decode per column, done.

## Codecs (the interesting bit)

The writer picks a codec per column:

- **Delta** — when a column is strictly monotonic, store `v0, v1-v0, v2-v1, ...` and let zigzag varints shrink small deltas. Perfect for timestamps and counters.
- **RLE** — when a column has lots of repeats, store `count, value` pairs. Perfect for status flags.
- **Raw** — everywhere else.

For a 5 000-row IoT log (timestamp + temperature + humidity + status), the writer picked `delta` for the timestamp, `raw` for the noisy float columns, and `RLE` for the status string. No manual tuning.

## Quickstart

```python
import chronoseries as cs

# Ingest a CSV
s = cs.Series.from_csv("sensor.csv")
s.write("sensor.cs")

# Read a window of rows
rows = cs.read("sensor.cs", start=100, end=200)
print(rows[0])
# {'t': 100, 'temp_c': 22.454, 'humidity': 50.136, 'status': 'OK'}

# Pull one column out and downsample it for a chart
reader = cs.Reader("sensor.cs")
temp = reader.column("temp_c")
buckets = cs.downsample(temp, bucket_size=500, reducer="mean")
```

## The full code

It's about 500 lines, ~70% codec plumbing and 30% reader/writer scaffolding. You can read the whole thing in one sitting: [`chronoseries/chronoseries.py`](https://github.com/AmSach/chronoseries/blob/main/chronoseries.py).

## Tests

14 tests cover round-trip, codec selection, dtype inference, range reads, downsamplers, edge cases (single row, large dataset, mixed types), and the CLI. `python -m unittest tests.test_chronoseries -v`.

## When NOT to use this

- If you have >10 GB of data, use DuckDB or Polars.
- If you need a query language, use SQLite or DuckDB.
- If you need concurrent writers, use a real database.
- If you need replication, use a real TSDB.

`chronoseries` is for the case where you can't reach for any of those — embedded targets, locked-down CI containers, single-file CLIs you want to drop into a customer's VM, or a teaching aid that shows the whole pipeline end to end.

## Try it

```bash
git clone https://github.com/AmSach/chronoseries.git
cd chronoseries
python demo.py
```

No `pip install`, no `poetry install`, no compiled wheels. Just `python`.

— Aman
