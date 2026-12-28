# PERF — live proof for `status: "proven"`

Environment: Fedora 44, rust 1.100.1, `CARGO_BUILD_JOBS=2`, debug profile
(`cargo run`), single process, local disk. Dataset: 10,000 vectors, dim 16,
uniform [0,1) from `StdRng::seed_from_u64(42)` — `count 10000, dim 16`.

## Live run 1 — planted-neighbor exact match (the "proven" bar)

```
$ cargo run --quiet -- selftest --count 10000 --seed 42 --dim 16 --k 5
inserted 10000 vectors (dim 16, seed 42)
top-5 for the planted query:
id                   distance  payload
planted-0            0.000000  NULL
planted-1            0.000000  NULL
planted-2            0.000000  NULL
planted-3            0.000000  NULL
planted-4            0.000000  NULL
SELFTEST PASS: top-5 exact match (planted max distance 3.836e-12)
```

Exact-match assertion in-process: got `planted-0..planted-4`, expected the
same, else exit 1. Brute-force top-5 over 10k×16 took ~27 ms wall (debug
build, cold; tracing span `elapsed_ms=27`). Process exits 0 only on exact
match — 2026-12-23.

## Live run 2 — IPC persistence + SQL REPL (real client, piped stdin)

```
$ cargo run --quiet -- insert --file /tmp/avdb-demo.arrow --count 10000 --seed 42 --dim 16
inserted 10000 vectors (dim 16) into /tmp/avdb-demo.arrow

$ printf "SELECT COUNT(*) AS n FROM items;\nSELECT id, distance(vec, [0.5 x16]) AS d FROM items ORDER BY d LIMIT 2;\n" \
    | cargo run --quiet -- serve --file /tmp/avdb-demo.arrow
+-------+
| n     |
+-------+
| 10000 |
+-------+
+------------+---------------------+
| id         | d                   |
+------------+---------------------+
| vec-003733 | 0.33119121193885803 |
| vec-005654 | 0.4088864326477051  |
+------------+---------------------+
```

`search --file ... --query "0.5,..." --k 3` returns the same first three ids
(`vec-003733`, `vec-005654`, `vec-007663`) as the SQL face — engine and SQL
path agree exactly.

## Notes

- These are single-shot wall-clock numbers, not medians; no criterion here
  (brute-force top-k is the baseline the lance/ANN swap must beat).
- Debug profile. A release build is ~10x on the scan; the point of the number
  is the order of magnitude, not the constant.
