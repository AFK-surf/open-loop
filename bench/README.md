# Storage benchmark

On a Linux test machine, put `minio`, `mc`, `redis-server`, `redis-cli`, Go,
`curl`, `setsid`, GNU `timeout`, and Python 3 on `PATH`. Keep loopback ports 8081, 8082, 9000,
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
Set `BENCH_PHASE_TIMEOUT` to a GNU `timeout` duration to cap each measured
phase. Phases run in separate process groups. When a phase exits or its time
limit expires, the runner stops any processes left in its group.

Run `bash bench/run_ab.sh ./open-loop-old ./open-loop-new` to compare two
executables. It runs `ha_mini` in old, new, old, new order and writes each
run's logs and `results.jsonl` into an A/B archive. Set `BENCH_AB_TIMEOUT`
to override the 260-second limit for each run.

For upgrade checks, set `BENCH_OLD_BIN` to the previous executable and use
`BENCH_STAGES="upgrade_local upgrade_s3" bash bench/bench.sh stages`. The
stages compare snapshots written before the upgrade, read after the upgrade,
and written and read after restarting the new executable.
