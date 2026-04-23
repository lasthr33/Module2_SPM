# SPM Modular Project: Module 2
## Partitioned Hash Join with Duplicates (Parallel Implementation)

**Student:** Davide Usai  
**Student ID:** 656629  
**Course:** SPM a.y. 25/26

---

## Project Description

The goal of this second module is to implement a complete **Partitioned Hash Join with duplicates** pipeline, parallelized using C++ threads. The project includes a reference sequential version and an optimized parallel version that adopts an adaptive strategy for partition management (**Dense Array** vs. **Sparse Flat Hash Table**).

The algorithm is organized into the following phases:

1. **Partitioning of R and S** — Computation of local histograms, global prefix sum, and physical record scatter.
2. **Local Join** — Independent execution of the join on each partition.
3. **Global Reduction** — Aggregation of partial results and checksums for validation.

---

## Technical Requirements

- **Compiler:** GCC (g++) with support for the **C++20** standard (required for `std::barrier`)
- **Libraries:** Standard C++ library with `pthread` support
- **Environment:** Tests executed on the SPM cluster (`node02`)

---

## Compilation
For compile the file for execute use the makefile.
To maximize performance and enable loop vectorization, the code should be compiled with the `-O3` optimization level.

### Parallel Version

```bash
g++ -O3 -std=c++20 -pthread hashjoin_par.cpp -o hashjoin_par
```

### Sequential Version (Baseline)

```bash
g++ -O3 -std=c++20 hashjoin_seq.cpp -o hashjoin_seq
```
---

## Usage

The executable accepts the following command-line parameters:

```bash
./hashjoin_par -nr <NR> -ns <NS> -seed <SEED> -max-key <K> -p <P> [-t <T> -verify]
```

| Parameter | Description |
| :--- | :--- |
| `-nr` | Number of records in relation R |
| `-ns` | Number of records in relation S |
| `-seed` | Seed for deterministic data generation |
| `-max-key` | Range of generated keys `[0, max-key)` |
| `-p` | Number of partitions (must be a power of 2) |
| `-t` | *(Optional)* Number of threads to use (default: hardware concurrency) |
| `-verify` | *(Optional)* Verify the result against the sequential version |

### Example Execution

```bash
./hashjoin_par -nr 100000000 -ns 100000000 -seed 42 -max-key 5000000 -p 8192 -t 32 -verify
```

---

## Correctness Validation

To ensure correctness, the output of the parallel version must exactly match the sequential baseline for the following values:
- `join_count` — Total number of matches found.
- `checksum1` and `checksum2` — Integrity checks for the paired data.

**1. Small Inputs (Automatic Naive Verifier)**
For very small inputs ($N \le 500$), the program automatically runs a built-in `naive_join_verifier` that performs an exhaustive $\mathcal{O}(|R| \times |S|)$ comparison to ensure the partitioning logic is flawless.

**2. Large Inputs (Sequential Baseline Check)**
To verify correctness on large datasets without polluting the performance measurement, use the `-verify` flag. This will run your parallel implementation, immediately followed by the sequential baseline, and automatically assert if the outputs match:

```bash
./hashjoin_par_6 -nr 10000000 -ns 10000000 -seed 42 -max-key 5000000 -p 1024 -t 16 -verify
```


---


## Automated Tests & Benchmarking

To reproduce the performance evaluation discussed in the report, two Bash scripts are provided:

**1. `runtest.sh`**
This is the main test suite used for the project evaluation. It executes:
- **Strong Scalability:** Tests the parallel version on a fixed workload ($100M$ records) across different thread counts and partition sizes ($P$).
- **Weak Scalability:** Scales the workload ($10M$ records per thread) and partitions proportionally to the number of threads to observe NUMA effects.
- **Adaptive Strategy Validation:** Tests the performance of the algorithm in extreme domains (Dense vs. Sparse), proving the effectiveness of the dynamic data structure switch.

**2. `Speedup.sh`**
A dedicated script used specifically to calculate the absolute speedup. It executes multiple runs of both the parallel and sequential versions across different values of $P$ and $T$, computing the median execution time and standard deviation. It outputs the results into CSV files (`speedup_par.csv` and `speedup_seq.csv`).

### How to run the tests:
Ensure the scripts have execution permissions, then run them directly in the cluster environment:

```bash
chmod +x runtest.sh Speedup.sh
./runtest.sh
./Speedup.sh
```
Ensure that for execute runtest.sh we have already compile hashjoin_adaptive_test.cpp