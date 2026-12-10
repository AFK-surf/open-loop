# Storage benchmark

On a Linux test machine, put `minio`, `mc`, `redis-server`, `redis-cli`, Go,
`curl`, and Python 3 on `PATH`. Keep loopback ports 8081, 8082, 9000,
9001, and 6390 free for the benchmark.

Run from the repository root with the pinned build toolchain on `PATH`:

```sh
bash scripts/build-server-beamc.sh
bash bench/bench.sh all
```

Set `OPEN_LOOP_BIN` to use an existing native executable. The script prints
its workspace path and writes phase measurements to `out/results.jsonl`,
with per-service logs in `out/`. Set `BENCH_WORK` to reuse a dedicated
benchmark workspace. The stages rebuild their fixture data there.
For a shorter baseline, run
`BENCH_STAGES=local_baseline bash bench/bench.sh stages`.
