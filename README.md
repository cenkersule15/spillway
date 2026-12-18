# Spillway

[Türkçe](README.tr.md) · [English](README.md) · [Deutsch](README.de.md) · [Polski](README.pl.md)

A small Rust query engine that computes filtered, grouped sums from Parquet even when its input buffer is too small to hold the rows. It projects two columns, sorts bounded batches, spills compact sorted runs, and merges matching groups on disk. DuckDB is used only to generate benchmark data and check the results; the engine does not invoke DuckDB.

## Query

```sql
SELECT group_id, COUNT(*) AS row_count, SUM(amount_cents) AS total_cents
FROM events
WHERE amount_cents >= 100
GROUP BY group_id
ORDER BY group_id;
```

The supported Parquet columns are `group_id` and `amount_cents`, both non-null signed BIGINTs. Column order does not matter. Values are integer cents, and sums are accumulated as signed 128-bit integers. Other columns are skipped. The scanner supports uncompressed, Snappy and Zstd Parquet and reads up to 4,096 rows per Arrow batch. This is a fixed query pipeline, not a SQL parser or a general-purpose database.

## Run on macOS or Linux

Install stable Rust with Cargo and Python 3.12. The benchmark uses BSD time on macOS and GNU time on Linux (install the `time` package if needed). From the project directory:

```sh
cargo build --locked --release
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python tests/verify.py
python tools/benchmark.py
```

The benchmark writes `benchmark-output/summary.csv`, individual trials, environment metadata and the generated Parquet dataset. Every trial checks the sorted result against DuckDB by comparing SHA-256 digests of the full CSVs. It reports the median wall-clock time and peak resident memory of the Rust process, with logical spill bytes counted separately. The timing includes Parquet decoding and result serialization. A single benchmark session does not control filesystem cache state.

To query the generated file directly with a 64 KiB row buffer and a 100-cent filter:

```sh
target/release/spillway 65536 100 benchmark-output/events.parquet > results.csv
```

The optional fourth argument selects an existing directory in which to create a temporary spill workspace. Use `-` as the input path for headerless integer pairs on stdin. The CSV goes to stdout; execution counters go to stderr as JSON.

## Execution

1. **Project and filter:** Read only the required Parquet columns and reject amounts below the threshold.
2. **Sort and combine:** Sort the buffered rows by group and reduce adjacent equal keys. If all rows fit, stream the final groups without spill.
3. **Spill:** Write fixed-width records containing a group key, count and sum. Merge equal-level runs as they arrive, so the manifest holds at most one run at each level.
4. **Merge and output:** Merge the remaining sorted runs using two readers and one writer. Emit one CSV record per group, in key order. Spill files are removed on normal exit and handled errors.

The supplied budget caps the **row buffer**, not process RSS. Arrow decoding, I/O buffers, allocator overhead and the small run manifest use additional memory. Spill counters measure logical bytes read and written by this engine; they do not represent physical disk traffic. Abrupt termination can leave the temporary directory behind.

### Extend the experiment

```sh
python tools/benchmark.py --rows 5000000 --groups 200000 \
  --budgets-kib 64 1024 65536 --repeat 3 --out benchmark-large
```

Compare spill bytes and runtime as the buffer changes. More groups generally leave fewer opportunities to combine rows before writing each sorted run. The DuckDB query in this project is a correctness oracle; the benchmark does not claim that Spillway is faster than DuckDB.

## Measured example

One Linux x86-64 run of the benchmark: 1,000,000 input rows, 840,095 selected,
100,000 output groups, three trials per budget. All nine result files matched
DuckDB exactly. Raw trials and environment metadata are in [docs/benchmark](docs/benchmark).

| Row buffer budget | Median runtime | Median peak RSS | Spill runs | Logical spill writes |
| --- | ---: | ---: | ---: | ---: |
| 64 KiB | 265 ms | 4.82 MiB | 206 | 162.72 MiB |
| 1 MiB | 143 ms | 5.78 MiB | 13 | 60.31 MiB |
| 16 MiB | 72 ms | 17.27 MiB | 0 | 0 MiB |

The 64 KiB setting completed with about 72% lower peak RSS than the 16 MiB
setting in this run, at the cost of more spill I/O and longer runtime.
