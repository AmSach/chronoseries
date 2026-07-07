#!/usr/bin/env python3
"""Tests for chronoseries."""
import csv
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from chronoseries import (  # noqa: E402
    CODEC_DELTA,
    CODEC_RAW,
    CODEC_RLE,
    DTYPE_FLOAT,
    DTYPE_INT,
    DTYPE_STR,
    Reader,
    Series,
    downsample,
)


def _write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


class TestSeriesWriteRead(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def _path(self, name):
        return os.path.join(self.tmp, name)

    def test_round_trip_int_column(self):
        csv_path = self._path("ints.csv")
        cs_path = self._path("ints.cs")
        rows = [(i, i * 2) for i in range(100)]
        _write_csv(csv_path, ["t", "v"], rows)
        s = Series.from_csv(csv_path)
        info = s.write(cs_path)
        self.assertEqual(info["n_rows"], 100)
        self.assertEqual(info["n_columns"], 2)
        r = Reader(cs_path)
        self.assertEqual(r.n_rows, 100)
        self.assertEqual(r.column("t"), list(range(100)))
        self.assertEqual(r.column("v"), [i * 2 for i in range(100)])

    def test_round_trip_float_column(self):
        csv_path = self._path("floats.csv")
        cs_path = self._path("floats.cs")
        rows = [(i, i * 1.5 + 0.1) for i in range(50)]
        _write_csv(csv_path, ["t", "v"], rows)
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        vals = r.column("v")
        for got, want in zip(vals, [i * 1.5 + 0.1 for i in range(50)]):
            self.assertAlmostEqual(got, want, places=9)

    def test_round_trip_string_column(self):
        csv_path = self._path("strs.csv")
        cs_path = self._path("strs.cs")
        rows = [(i, "alpha") if i % 2 == 0 else (i, "beta") for i in range(20)]
        _write_csv(csv_path, ["t", "label"], rows)
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        self.assertEqual(r.column("label"), ["alpha" if i % 2 == 0 else "beta" for i in range(20)])

    def test_monotonic_int_uses_delta_codec(self):
        csv_path = self._path("mono.csv")
        cs_path = self._path("mono.cs")
        _write_csv(csv_path, ["t"], [(i,) for i in range(200)])
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        # 200 monotonic ints should be delta-encoded
        self.assertEqual(r.columns[0].codec, CODEC_DELTA)

    def test_repeated_string_uses_rle_codec(self):
        csv_path = self._path("rep.csv")
        cs_path = self._path("rep.cs")
        rows = [(i, "ALERT" if i % 3 == 0 else "INFO") for i in range(150)]
        _write_csv(csv_path, ["t", "lvl"], rows)
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        self.assertEqual(r.columns[1].codec, CODEC_RLE)

    def test_as_dicts(self):
        csv_path = self._path("d.csv")
        cs_path = self._path("d.cs")
        _write_csv(csv_path, ["a", "b", "c"], [(i, i * 2, f"row{i}") for i in range(10)])
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        rows = r.as_dicts()
        self.assertEqual(len(rows), 10)
        self.assertEqual(rows[0], {"a": 0, "b": 0, "c": "row0"})
        self.assertEqual(rows[9], {"a": 9, "b": 18, "c": "row9"})

    def test_as_dicts_subset(self):
        csv_path = self._path("d2.csv")
        cs_path = self._path("d2.cs")
        _write_csv(csv_path, ["a", "b", "c"], [(i, i * 2, f"r{i}") for i in range(5)])
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        rows = r.as_dicts(["a", "c"])
        self.assertEqual(rows[2], {"a": 2, "c": "r2"})


class TestDownsample(unittest.TestCase):
    def test_mean(self):
        vals = list(range(100))
        out = downsample(vals, 10, "mean")
        self.assertEqual(len(out), 10)
        self.assertEqual(out[0], 4.5)  # mean of 0..9
        self.assertEqual(out[9], 94.5)  # mean of 90..99

    def test_min_max_last(self):
        vals = [float(i) for i in range(50)]
        self.assertEqual(downsample(vals, 10, "min")[0], 0.0)
        self.assertEqual(downsample(vals, 10, "max")[0], 9.0)
        self.assertEqual(downsample(vals, 10, "last")[0], 9.0)
        self.assertEqual(downsample(vals, 10, "first")[0], 0.0)

    def test_empty_buckets(self):
        out = downsample([], 5, "mean")
        self.assertEqual(out, [])


class TestCLI(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def _path(self, name):
        return os.path.join(self.tmp, name)

    def test_write_and_read_cli(self):
        from chronoseries import _cli
        csv_path = self._path("in.csv")
        cs_path = self._path("out.cs")
        _write_csv(csv_path, ["x"], [(i,) for i in range(10)])
        rc = _cli(["write", csv_path, cs_path])
        self.assertEqual(rc, 0)
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            _cli(["read", cs_path, "x"])
        output = buf.getvalue().strip().split("\n")
        self.assertEqual(len(output), 10)
        self.assertEqual(output[0], "0")
        self.assertEqual(output[9], "9")


class TestEdgeCases(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def _path(self, name):
        return os.path.join(self.tmp, name)

    def test_single_row(self):
        csv_path = self._path("one.csv")
        cs_path = self._path("one.cs")
        _write_csv(csv_path, ["t", "v"], [(0, 42.0)])
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        self.assertEqual(r.column("v"), [42.0])

    def test_large_dataset_roundtrip(self):
        csv_path = self._path("big.csv")
        cs_path = self._path("big.cs")
        rows = [(i, i * 0.5) for i in range(5000)]
        _write_csv(csv_path, ["t", "v"], rows)
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        self.assertEqual(len(r.column("v")), 5000)
        # spot-check
        self.assertEqual(r.column("t")[4999], 4999)
        self.assertAlmostEqual(r.column("v")[1234], 1234 * 0.5, places=9)

    def test_mixed_types_inferred(self):
        csv_path = self._path("mix.csv")
        cs_path = self._path("mix.cs")
        _write_csv(csv_path, ["a", "b", "c"], [
            ("1", "1.5", "hello"),
            ("2", "2.5", "world"),
            ("3", "3.5", "foo"),
        ])
        Series.from_csv(csv_path).write(cs_path)
        r = Reader(cs_path)
        self.assertEqual(r.columns[0].dtype, DTYPE_INT)
        self.assertEqual(r.columns[1].dtype, DTYPE_FLOAT)
        self.assertEqual(r.columns[2].dtype, DTYPE_STR)


if __name__ == "__main__":
    unittest.main(verbosity=2)
