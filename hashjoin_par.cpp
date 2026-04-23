#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <limits>
#include <string>
#include <unordered_map>
#include <vector>
#include <thread>
#include "hpc_helpers.hpp"
#include <cmath>
#include <barrier>

// ------------------------------------------------------------
// Record definition
// ------------------------------------------------------------
struct Record {
    no_init_t<std::uint64_t> key{};
};

struct PartitionedRelation {
    std::vector<Record> data;
    std::vector<std::size_t> begin;
    std::vector<std::size_t> end;
};

struct JoinResult {
    std::uint64_t join_count = 0;
    std::uint64_t checksum1 = 0;
    std::uint64_t checksum2 = 0;
};

// ------------------------------------------------------------
// Utility: command-line parsing
// ------------------------------------------------------------
static bool read_arg_u64(int argc, char** argv, const std::string& name, std::uint64_t& out) {
    for (int i = 1; i + 1 < argc; ++i) {
        if (name == argv[i]) {
            out = std::strtoull(argv[i + 1], nullptr, 10);
            return true;
        }
    }
    return false;
}

static bool has_arg(int argc, char** argv, const std::string& name) {
    for (int i = 1; i < argc; ++i) {
        if (name == argv[i]) return true;
    }
    return false;
}

static void usage(const char* prog) {
    std::cerr
        << "Usage:\n"
        << "  " << prog << " -nr NR -ns NS -seed SEED -max-key K -p P [-t T] [-verify]\n\n"
        << "Parameters:\n"
        << "  -nr         Number of records in relation R\n"
        << "  -ns         Number of records in relation S\n"
        << "  -seed       Deterministic seed\n"
        << "  -max-key    Keys are generated in [0, max-key)\n"
        << "  -p          Number of partitions (power of two required)\n"
        << "  -t          Number of threads (default: hardware concurrency)\n"
        << "  -verify     Run sequential baseline and compare results\n";
}

static bool is_power_of_two(std::uint32_t x) {
    return x != 0 && (x & (x - 1U)) == 0;
}

// ------------------------------------------------------------
// Deterministic pseudo-random generation
// ------------------------------------------------------------
static inline std::uint64_t splitmix64_mix(std::uint64_t x) {
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    x = x ^ (x >> 31);
    return x;
}

static inline std::uint64_t splitmix64(std::uint64_t x) {
    return splitmix64_mix(x + 0x9e3779b97f4a7c15ULL);
}

static inline std::uint64_t splitmix64_next(std::uint64_t& state) {
    state += 0x9e3779b97f4a7c15ULL;
    return splitmix64_mix(state);
}

static std::vector<Record> generate_relation(std::size_t n, std::uint64_t seed, std::uint64_t max_key) {
    std::vector<Record> out(n);
    std::uint64_t state = seed;
    for (std::size_t i = 0; i < n; ++i) {
        const std::uint64_t r = splitmix64_next(state);
        out[i].key = (max_key == 0) ? 0ULL : (r % max_key);
    }
    return out;
}

static inline std::uint32_t compute_partition_id(std::uint64_t key, std::uint32_t p) {
    return static_cast<std::uint32_t>(key & static_cast<std::uint64_t>(p - 1U));
}

// ------------------------------------------------------------
// PARALLEL IMPLEMENTATION (Module 2)
// ------------------------------------------------------------


// ------------------------------------------------------------
// Local join on one partition
// ------------------------------------------------------------
static JoinResult join_one_partition(const PartitionedRelation& Rpart,
                                     const PartitionedRelation& Spart,
                                     std::uint32_t pid,
                                     std::vector<std::uint32_t>& counts,
                                     std::uint32_t shift
                                    ) {
    JoinResult result{};

    const std::size_t r_begin = Rpart.begin[pid];
    const std::size_t r_end = Rpart.end[pid];
    const std::size_t s_begin = Spart.begin[pid];
    const std::size_t s_end = Spart.end[pid];

    if (r_begin == r_end || s_begin == s_end) {
        return result;
    }

    std::fill(counts.begin(), counts.end(), 0);
    
    // 2. Build Phase
    for (std::size_t i = r_begin; i < r_end; ++i) {
        std::size_t idx = Rpart.data[i].key >> shift;
        counts[idx]++;
    }

    // 3. Probe Phase
    for (std::size_t i = s_begin; i < s_end; ++i) {
        const std::uint64_t k = Spart.data[i].key;
        std::size_t idx = k >> shift;
        const std::uint32_t multiplicity = counts[idx];

        if (multiplicity > 0) {
            result.join_count += multiplicity;
            result.checksum1 += splitmix64(k) * multiplicity;
            result.checksum2 += splitmix64(k ^ 0x9e3779b97f4a7c15ULL) * multiplicity;
        }
    }

    return result;
}
static JoinResult join_one_partition_sparse(const PartitionedRelation& Rpart,
                                            const PartitionedRelation& Spart,
                                            std::uint32_t pid,
                                            std::vector<std::uint64_t>& table_keys,
                                            std::vector<std::uint32_t>& table_counts) {
    JoinResult result{};
    const std::size_t r_begin = Rpart.begin[pid];
    const std::size_t r_end = Rpart.end[pid];
    const std::size_t s_begin = Spart.begin[pid];
    const std::size_t s_end = Spart.end[pid];
    

    if (r_begin == r_end || s_begin == s_end) return result;

    const std::uint64_t EMPTY = std::numeric_limits<std::uint64_t>::max();
    
    std::size_t capacity = table_keys.size();
    std::size_t mask = capacity - 1;

    std::fill(table_keys.begin(), table_keys.end(), EMPTY);
    std::fill(table_counts.begin(), table_counts.end(), 0);

    // 1. Build Phase 
    for (std::size_t i = r_begin; i < r_end; ++i) {
        const std::uint64_t k = Rpart.data[i].key;
        std::size_t idx = splitmix64(k) & mask;

        while (table_keys[idx] != EMPTY && table_keys[idx] != k) {
            idx = (idx + 1) & mask;
        }
        table_keys[idx] = k;
        table_counts[idx]++;
    }

    // 2. Probe Phase
    for (std::size_t i = s_begin; i < s_end; ++i) {
        const std::uint64_t k = Spart.data[i].key;
        std::uint64_t hash_k = splitmix64(k);
        std::size_t idx = hash_k & mask;

        while (table_keys[idx] != EMPTY) {
            if (table_keys[idx] == k) {
                const std::uint32_t multiplicity = table_counts[idx];
                result.join_count += multiplicity;
                result.checksum1 += hash_k * multiplicity;
                result.checksum2 += splitmix64(k ^ 0x9e3779b97f4a7c15ULL) * multiplicity;
                break; 
            }
            idx = (idx + 1) & mask;
        }
    }

    return result;
}
static JoinResult partitioned_hash_join_parallel(const std::vector<Record>& R,
                                                 const std::vector<Record>& S,
                                                 std::uint32_t p, unsigned int num_threads, std::uint64_t max_key){
    std::size_t n_R = R.size();
    std::size_t n_S = S.size();

    //variabili condivise
    std::vector<std::vector<std::size_t>> local_hists_R(num_threads, std::vector<std::size_t>(p, 0));
    std::vector<std::vector<std::size_t>> local_offsets_R(num_threads, std::vector<std::size_t>(p, 0));
    PartitionedRelation Rpart;
    Rpart.data.resize(n_R);
    Rpart.begin.resize(p);
    Rpart.end.resize(p);

    std::vector<std::vector<std::size_t>> local_hists_S(num_threads, std::vector<std::size_t>(p, 0));
    std::vector<std::vector<std::size_t>> local_offsets_S(num_threads, std::vector<std::size_t>(p, 0));
    PartitionedRelation Spart;
    Spart.data.resize(n_S);
    Spart.begin.resize(p);
    Spart.end.resize(p);
    
    
    std::vector<JoinResult> thread_results(num_threads);

    std::barrier sync_point(num_threads);

    // variabili per suddividere il lavoro
    std::size_t chunk_R = n_R / num_threads;
    std::size_t remainder_R = n_R % num_threads;
    std::size_t chunk_S = n_S / num_threads;
    std::size_t remainder_S = n_S % num_threads;
    std::size_t chunk = p / num_threads;
    std::size_t remainder = p % num_threads;

    unsigned int shift = static_cast<int>(log2(p));
    // Stima elementi medi per partizione
    
    // array_size per il dense path: deve coprire le chiavi ridotte dallo shift
    std::size_t array_size = (max_key >> shift) + 1;
    // Soglia: usa dense solo se l'array è piccolo RISPETTO ai dati reali
    bool use_dense = (array_size <= (n_R / p) * 10);
    std::vector<std::chrono::time_point<std::chrono::steady_clock>> t_pts(7);
    std::cout << "use_dense=" << (use_dense ? "Yes" : "No") << "\n";
    auto Super_Worker=[&](unsigned int thread_id){
        
        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[0] = std::chrono::steady_clock::now();
        }
        sync_point.arrive_and_wait();
        //LOCAL HISTOGRAMS R
        
        std::size_t start_R = thread_id * chunk_R + std::min(static_cast<std::size_t>(thread_id), remainder_R);
        std::size_t end_R = start_R + chunk_R + (thread_id < remainder_R ? 1 : 0);

        auto& my_hist_R = local_hists_R[thread_id];
        for (std::size_t i = start_R; i < end_R; ++i) {
            const std::uint32_t pid = compute_partition_id(R[i].key, p);
            ++my_hist_R[pid];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[1] = std::chrono::steady_clock::now();
        }
        //PREFIX SUM R
        if (thread_id == 0) {
            std::size_t current_global_offset = 0;
            for (std::uint32_t pid = 0; pid < p; ++pid) {
                Rpart.begin[pid] = current_global_offset;
                for (unsigned int t = 0; t < num_threads; ++t){
                    local_offsets_R[t][pid] = current_global_offset;
                    current_global_offset += local_hists_R[t][pid];
                }
                Rpart.end[pid] = current_global_offset;
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[2] = std::chrono::steady_clock::now();
        }
        //SCATTER R
        auto my_offsets_R = local_offsets_R[thread_id];
        for (std::size_t i = start_R; i < end_R; ++i) {
            const std::uint32_t pid = compute_partition_id(R[i].key, p);
            Rpart.data[my_offsets_R[pid]++] = R[i];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[3] = std::chrono::steady_clock::now();
        }
         //LOCAL HISTOGRAMS S
        std::size_t start_S = thread_id * chunk_S + std::min(static_cast<std::size_t>(thread_id), remainder_S);
        std::size_t end_S = start_S + chunk_S + (thread_id < remainder_S ? 1 : 0);

        auto& my_hist_S = local_hists_S[thread_id];
        for (std::size_t i = start_S; i < end_S; ++i) {
            const std::uint32_t pid = compute_partition_id(S[i].key, p);
            ++my_hist_S[pid];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[4] = std::chrono::steady_clock::now();
        }

        //PREFIX SUM S
        if (thread_id == 0) {
            std::size_t current_global_offset = 0;
            for (std::uint32_t pid = 0; pid < p; ++pid) {
                Spart.begin[pid] = current_global_offset;
                for (unsigned int t = 0; t < num_threads; ++t){
                    local_offsets_S[t][pid] = current_global_offset;
                    current_global_offset += local_hists_S[t][pid];
                }
                Spart.end[pid] = current_global_offset;
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) {
            t_pts[5] = std::chrono::steady_clock::now();
        }
        
        //SCATTER S
        auto my_offsets_S = local_offsets_S[thread_id];
        for (std::size_t i = start_S; i < end_S; ++i) {
            const std::uint32_t pid = compute_partition_id(S[i].key, p);
            Spart.data[my_offsets_S[pid]++] = S[i];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0){
            t_pts[6] = std::chrono::steady_clock::now();
        }
        //JOIN
        
        JoinResult local_total{};
        std::size_t start = thread_id * chunk + std::min(static_cast<std::size_t>(thread_id), remainder);
        std::size_t end = start + chunk + (thread_id < remainder ? 1 : 0);
        std::vector<std::uint32_t> dense_counts;
        
        std::vector<std::uint64_t> sparse_keys;
        std::vector<std::uint32_t> sparse_counts;
  
        if (use_dense) {
            dense_counts.resize(array_size, 0);
        } else {
            // 1. Troviamo la partizione più grande assegnata a questo thread
            std::size_t max_elements = 0;
            for (unsigned int pid = start; pid < end; ++pid) {
                std::size_t current_elements = Rpart.end[pid] - Rpart.begin[pid];
                if (current_elements > max_elements) {
                    max_elements = current_elements;
                }
            }
            // 2. Calcoliamo la capacity (potenza di 2) per la Hash Table Sparsa.
            // Moltiplichiamo per 3 per garantire un Load Factor < 0.33 
            std::size_t sparse_capacity = 1;
            while (sparse_capacity < max_elements * 3) {
                sparse_capacity *= 2;
            }

            sparse_keys.resize(sparse_capacity, std::numeric_limits<std::uint64_t>::max());
            sparse_counts.resize(sparse_capacity, 0);
        }
        for (unsigned int pid = start; pid < end; ++pid) {
            JoinResult local{};
             if (use_dense) {
                local = join_one_partition(Rpart, Spart, pid, dense_counts, shift);
            } else {
                local = join_one_partition_sparse(Rpart,Spart, pid,sparse_keys, sparse_counts);
            }

            local_total.join_count += local.join_count;
            local_total.checksum1 += local.checksum1;
            local_total.checksum2 += local.checksum2;
        }

        // Salvataggio nel vettore dei risultati parziali
        thread_results[thread_id] = local_total;

    };
    std::vector<std::thread> threads;
    for (unsigned int i = 0; i < num_threads; ++i) {
        threads.emplace_back(Super_Worker, i);
    }
    for (auto& t : threads) {
        t.join();
    }
    auto Super_End = std::chrono::steady_clock::now();

    JoinResult total{};
    for (const auto& tr : thread_results) {
        total.join_count += tr.join_count;
        total.checksum1 += tr.checksum1;
        total.checksum2 += tr.checksum2;
    }
    std::cout << "----- Timing(seconds) -----\n";
    std::cout << "# elapsed time (Local_Histograms R): " << std::chrono::duration<double>(t_pts[1] - t_pts[0]).count() << " s\n";
    std::cout << "# elapsed time (Prefix_Sum R): "       << std::chrono::duration<double>(t_pts[2] - t_pts[1]).count() << " s\n";
    std::cout << "# elapsed time (Scatter R): "          << std::chrono::duration<double>(t_pts[3] - t_pts[2]).count() << " s\n";
    std::cout << "# elapsed time (Local_Histograms S): " << std::chrono::duration<double>(t_pts[4] - t_pts[3]).count() << " s\n";
    std::cout << "# elapsed time (Prefix_Sum S): "       << std::chrono::duration<double>(t_pts[5] - t_pts[4]).count() << " s\n";
    std::cout << "# elapsed time (Scatter S): "          << std::chrono::duration<double>(t_pts[6] - t_pts[5]).count() << " s\n";
    std::cout << "# elapsed time (Join): "               << std::chrono::duration<double>(Super_End - t_pts[6]).count() << " s\n";
    return total;
}



// ------------------------------------------------------------
// SEQUENTIAL BASELINE
// ------------------------------------------------------------

static PartitionedRelation partition_relation_seq(const std::vector<Record>& rel, std::uint32_t p) {
    std::vector<std::size_t> hist(p, 0);
    for (const auto& rec : rel) hist[compute_partition_id(rec.key, p)]++;

    std::vector<std::size_t> begin(p, 0);
    std::size_t running = 0;
    for (std::uint32_t i = 0; i < p; ++i) {
        begin[i] = running;
        running += hist[i];
    }

    std::vector<Record> data(rel.size());
    std::vector<std::size_t> next = begin;
    for (const auto& rec : rel) data[next[compute_partition_id(rec.key, p)]++] = rec;

    std::vector<std::size_t> end(p);
    for (std::uint32_t i = 0; i < p; ++i) end[i] = begin[i] + hist[i];

    return {std::move(data), std::move(begin), std::move(end)};
}

static JoinResult join_one_partition_seq(const PartitionedRelation& Rpart, const PartitionedRelation& Spart, std::uint32_t pid) {
    JoinResult result{};
    const std::size_t r_begin = Rpart.begin[pid], r_end = Rpart.end[pid];
    const std::size_t s_begin = Spart.begin[pid], s_end = Spart.end[pid];
    if (r_begin == r_end || s_begin == s_end) return result;

    std::unordered_map<std::uint64_t, std::uint32_t> countR;
    for (std::size_t i = r_begin; i < r_end; ++i) countR[Rpart.data[i].key]++;

    for (std::size_t i = s_begin; i < s_end; ++i) {
        auto it = countR.find(Spart.data[i].key);
        if (it != countR.end()) {
            std::uint32_t mult = it->second;
            result.join_count += mult;
            result.checksum1 += splitmix64(Spart.data[i].key) * mult;
            result.checksum2 += splitmix64(Spart.data[i].key ^ 0x9e3779b97f4a7c15ULL) * mult;
        }
    }
    return result;
}

static JoinResult partitioned_hash_join_sequential(const std::vector<Record>& R, const std::vector<Record>& S, std::uint32_t p) {
    const PartitionedRelation Rpart = partition_relation_seq(R, p);
    const PartitionedRelation Spart = partition_relation_seq(S, p);
    JoinResult total{};
    for (std::uint32_t pid = 0; pid < p; ++pid) {
        const JoinResult local = join_one_partition_seq(Rpart, Spart, pid);
        total.join_count += local.join_count;
        total.checksum1 += local.checksum1;
        total.checksum2 += local.checksum2;
    }
    return total;
}

// ------------------------------------------------------------
// Verifier for very small inputs
// ------------------------------------------------------------
static JoinResult naive_join_verifier(const std::vector<Record>& R, const std::vector<Record>& S) {
    JoinResult result{};
    for (const auto& r : R) {
        for (const auto& s : S) {
            if (r.key == s.key) {
                result.join_count += 1;
                result.checksum1 += splitmix64(r.key);
                result.checksum2 += splitmix64(r.key ^ 0x9e3779b97f4a7c15ULL);
            }
        }
    }
    return result;
}

// ------------------------------------------------------------
// Main
// ------------------------------------------------------------
int main(int argc, char** argv) {
    std::uint64_t nr = 0, ns = 0, seed = 0, max_key = 0, p = 0, t = 0;

    if (!read_arg_u64(argc, argv, "-nr", nr) ||
        !read_arg_u64(argc, argv, "-ns", ns) ||
        !read_arg_u64(argc, argv, "-seed", seed) ||
        !read_arg_u64(argc, argv, "-max-key", max_key) ||
        !read_arg_u64(argc, argv, "-p", p)) {
        usage(argv[0]);
        return 1;
    }
    
    read_arg_u64(argc, argv, "-t", t);
    bool run_verification = has_arg(argc, argv, "-verify");

    if (p > std::numeric_limits<std::uint32_t>::max()) {
        std::cerr << "Error: P too large.\n";
        return 1;
    }
    const std::uint32_t P = static_cast<std::uint32_t>(p);

    if (!is_power_of_two(P)) {
        std::cerr << "Error: in this reference implementation, P must be a power of two.\n";
        return 1;
    }

    const std::size_t NR = static_cast<std::size_t>(nr);
    const std::size_t NS = static_cast<std::size_t>(ns);

    const auto R = generate_relation(NR, seed, max_key);
    const auto S = generate_relation(NS, seed ^ 0xdeadebdecdeedef1ULL, max_key);

    unsigned int num_threads = (t == 0) ? std::thread::hardware_concurrency() : static_cast<unsigned int>(t);
    if (num_threads == 0) num_threads = 4;

    std::cout << "NR=" << NR << " NS=" << NS << " P=" << P << " Threads=" << num_threads << "\n";

    // 1. ESECUZIONE PARALLELA (Misurata)
    const auto t0 = std::chrono::steady_clock::now();
    const JoinResult res_par = partitioned_hash_join_parallel(R, S, P, num_threads, max_key);
    const auto t1 = std::chrono::steady_clock::now();
    const double sec_par = std::chrono::duration<double>(t1 - t0).count();

    std::cout << "join_count=" << res_par.join_count << "\n";
    std::cout << "checksum1=" << res_par.checksum1 << "\n";
    std::cout << "checksum2=" << res_par.checksum2 << "\n";
    std::cout << std::fixed << std::setprecision(6) << "time_sec=" << sec_par << "\n";

    // 2. VALIDAZIONE FORTE (Piccoli input)
    if (NR <= 500 && NS <= 500) {
        const JoinResult naive = naive_join_verifier(R, S);
        bool match = (res_par.join_count == naive.join_count);
        std::cout << "Naive Verifier: " << (match ? "OK" : "ERROR") << "\n";
    }

    // 3. VALIDAZIONE SEQUENZIALE (Opzionale per grandi input)
    if (run_verification) {
        std::cout << "\n--- Running Sequential Baseline for Verification ---\n";
        const auto tv0 = std::chrono::steady_clock::now();
        const JoinResult res_seq = partitioned_hash_join_sequential(R, S, P);
        const auto tv1 = std::chrono::steady_clock::now();
        
        bool match = (res_par.join_count == res_seq.join_count && res_par.checksum1 == res_seq.checksum1);
        std::cout << "Sequential Time: " << std::chrono::duration<double>(tv1 - tv0).count() << " s\n";
        std::cout << "VERIFICATION: " << (match ? "PASSED" : "FAILED") << "\n";
    }

    return 0;
}