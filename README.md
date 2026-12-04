# 🦝 Revisiting Read-Driven Compaction in LSM-Trees

**Observe read costs. Choose worthwhile compactions. Align with writes.**

[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue)](INSTALL.md)
[![Benchmark: db_bench](https://img.shields.io/badge/benchmark-db__bench-green)](#quick-start)
[![License](https://img.shields.io/badge/license-Apache%202.0%20%2F%20GPLv2-blue)](#license)

This repository contains the RocksDB-based implementation accompanying our
**IEEE ICDE 2027 submission (Paper ID: 2123)**:

---

`<a id="overview"></a>`

## 🔍 Overview

RACCOON uses read-path observations to decide when compaction is worthwhile and
which SSTables should participate. It combines three mechanisms:

| Mechanism                        | Purpose                                                                                                |
| -------------------------------- | ------------------------------------------------------------------------------------------------------ |
| ⏱️ Miss-latency profiling      | Track per-SSTable hits, misses, and accumulated miss latency.                                          |
| ⚖️ Efficiency-based admission  | Compare the expected read benefit of a complete compaction candidate against its modeled rewrite cost. |
| 🔗 Write-aligned selection (WAS) | Prefer candidates that also serve projected write-side maintenance.                                    |

The scripts in [`script/`](script/) provide a small, self-contained evaluation
with random writes and random reads. They compare ordinary RocksDB compaction,
read-triggered compaction (RTC), and RACCOON using the same benchmark binary and
workload settings. No external datasets are required.

---

## 🛠️ Build Instructions

The benchmark instructions below target **Linux** with Bash, GNU Make, Git,
a C++20 compiler (GCC 11 or newer), and gflags 2.2 or newer.
On Ubuntu, install the build tools and optional compression libraries:

```bash
sudo apt-get update
sudo apt-get install -y build-essential git libgflags-dev \
  libsnappy-dev zlib1g-dev libbz2-dev liblz4-dev libzstd-dev

git clone https://github.com/ErosBryant/RACCOON.git
cd RACCOON
AUTO_CLEAN=1 make -j"$(nproc)" DEBUG_LEVEL=0 db_bench
./db_bench --version
```

`DEBUG_LEVEL=0` builds the release benchmark. If compiler memory usage is too
high, reduce the number of parallel jobs. See [INSTALL.md](INSTALL.md) for
additional build options and supported platforms.

---

`<a id="quick-start"></a>`

## 🚀 Quick Start

After building `db_bench`, run `fillrandom` with RACCOON enabled from the
repository root.

```bash
MODE=rac bash script/fillrandom.sh
```

The script enables RACCOON with `--enable_rac=true --rac_design_option=3` and
performs 1,000,000 random writes by default. It then flushes the database, waits
for compaction, and prints statistics. The database is created at
`benchmark-data/rac` and the log is saved to
`benchmark-results/manual/rac_fillrandom.*.log`.

Set `NUM` to change the number of writes. Set `DB_ROOT` to a new directory to
repeat the load, since the script requires a fresh database path.

`fillrandom` loads the database. To exercise read-driven compaction afterward,
run `MODE=rac bash script/readrandom.sh` with the same `DB_ROOT` and `NUM`.
