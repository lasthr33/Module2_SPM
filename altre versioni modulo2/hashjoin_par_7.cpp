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
static void usage(const char* prog) {
    std::cerr
        << "Usage:\n"
        << "  " << prog << " -nr NR -ns NS -seed SEED -max-key K -p P\n\n"
        << "Parameters:\n"
        << "  -nr         Number of records in relation R\n"
        << "  -ns         Number of records in relation S\n"
        << "  -seed       Deterministic seed\n"
        << "  -max-key    Keys are generated in [0, max-key)\n"
        << "  -p          Number of partitions (power of two required in this reference code)\n"
        << "  -t          Number of threads to use (default: number of hardware threads)\n";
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


// ------------------------------------------------------------
// mapping
// ------------------------------------------------------------

static inline std::uint32_t compute_partition_id(std::uint64_t key, std::uint32_t p) {
    return static_cast<std::uint32_t>(key & static_cast<std::uint64_t>(p - 1U));
}



struct PartitionedRelation {
    std::vector<Record> data;
    std::vector<std::size_t> begin;
    std::vector<std::size_t> end;
};



// ------------------------------------------------------------
// Join result
// ------------------------------------------------------------
struct JoinResult {
    std::uint64_t join_count = 0;
    std::uint64_t checksum1 = 0;
    std::uint64_t checksum2 = 0;
};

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

    // ------------------------------------------------------------
    // SETUP RADIX MULTI-PASS
    // ------------------------------------------------------------
    unsigned int shift = static_cast<unsigned int>(log2(p));
    // Se p è grande, facciamo il primo pass su 8 bit (256 macro-partizioni).
    unsigned int shift_1 = std::min(shift, 8u);
    unsigned int macro_p = 1u << shift_1;
    unsigned int macro_mask = macro_p - 1;
    // Il secondo pass userà i bit rimanenti
    unsigned int shift_2 = shift - shift_1;
    unsigned int micro_p = 1u << shift_2;
    unsigned int micro_mask = micro_p - 1;

    // Buffer temporanei per il Passo 1
    std::vector<Record> R_tmp(n_R);
    std::vector<Record> S_tmp(n_S);

    // Variabili condivise per R (Passo 1)
    std::vector<std::vector<std::size_t>> local_hists_R_macro(num_threads, std::vector<std::size_t>(macro_p, 0));
    std::vector<std::vector<std::size_t>> local_offsets_R_macro(num_threads, std::vector<std::size_t>(macro_p, 0));
    std::vector<std::size_t> macro_begin_R(macro_p, 0);
    std::vector<std::size_t> macro_end_R(macro_p, 0);

    PartitionedRelation Rpart;
    Rpart.data.resize(n_R);
    Rpart.begin.resize(p, 0);
    Rpart.end.resize(p, 0);

    // Variabili condivise per S (Passo 1)
    std::vector<std::vector<std::size_t>> local_hists_S_macro(num_threads, std::vector<std::size_t>(macro_p, 0));
    std::vector<std::vector<std::size_t>> local_offsets_S_macro(num_threads, std::vector<std::size_t>(macro_p, 0));
    std::vector<std::size_t> macro_begin_S(macro_p, 0);
    std::vector<std::size_t> macro_end_S(macro_p, 0);

    PartitionedRelation Spart;
    Spart.data.resize(n_S);
    Spart.begin.resize(p, 0);
    Spart.end.resize(p, 0);
    
    std::vector<JoinResult> thread_results(num_threads);
    std::barrier sync_point(num_threads);

    // Variabili per suddividere il lavoro sui dati originali
    std::size_t chunk_R = n_R / num_threads;
    std::size_t remainder_R = n_R % num_threads;
    std::size_t chunk_S = n_S / num_threads;
    std::size_t remainder_S = n_S % num_threads;
    
    // Variabili per suddividere il lavoro di Join finale e Micro-Partizionamento
    std::size_t chunk_macro = macro_p / num_threads;
    std::size_t rem_macro = macro_p % num_threads;
    std::size_t chunk_p = p / num_threads;
    std::size_t rem_p = p % num_threads;

    std::size_t array_size = (max_key >> shift) + 1;
    std::vector<std::chrono::time_point<std::chrono::steady_clock>> t_pts(7);

    // =========================================================================
    // SUPER WORKER
    // =========================================================================
    auto Super_Worker=[&](unsigned int thread_id){
        
        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[0] = std::chrono::steady_clock::now();
        sync_point.arrive_and_wait();

        // ------------------------------------------------------------
        // FASE 1: RADIX PASS 1 - Tabella R (Macro-Partizionamento)
        // ------------------------------------------------------------
        std::size_t start_R = thread_id * chunk_R + std::min(static_cast<std::size_t>(thread_id), remainder_R);
        std::size_t end_R = start_R + chunk_R + (thread_id < remainder_R ? 1 : 0);

        auto& my_hist_R = local_hists_R_macro[thread_id];
        for (std::size_t i = start_R; i < end_R; ++i) {
            std::uint32_t pid = compute_partition_id(R[i].key, p);
            std::uint32_t macro_pid = pid & macro_mask; // Bit bassi
            ++my_hist_R[macro_pid];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[1] = std::chrono::steady_clock::now();

        if (thread_id == 0) {
            std::size_t current_offset = 0;
            for (std::uint32_t m = 0; m < macro_p; ++m) {
                macro_begin_R[m] = current_offset;
                for (unsigned int t = 0; t < num_threads; ++t){
                    local_offsets_R_macro[t][m] = current_offset;
                    current_offset += local_hists_R_macro[t][m];
                }
                macro_end_R[m] = current_offset;
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[2] = std::chrono::steady_clock::now();

        auto my_offsets_R = local_offsets_R_macro[thread_id];
        for (std::size_t i = start_R; i < end_R; ++i) {
            std::uint32_t pid = compute_partition_id(R[i].key, p);
            std::uint32_t macro_pid = pid & macro_mask;
            R_tmp[my_offsets_R[macro_pid]++] = R[i]; // Scrittura buffer temporaneo
        }
        sync_point.arrive_and_wait();

        // ------------------------------------------------------------
        // FASE 2: RADIX PASS 2 - Tabella R (Micro-Partizionamento Indipendente)
        // ------------------------------------------------------------
        std::size_t start_m = thread_id * chunk_macro + std::min(static_cast<std::size_t>(thread_id), rem_macro);
        std::size_t end_m = start_m + chunk_macro + (thread_id < rem_macro ? 1 : 0);

        for (std::size_t m = start_m; m < end_m; ++m) {
            std::size_t m_start = macro_begin_R[m];
            std::size_t m_end = macro_end_R[m];

            std::vector<std::size_t> micro_hist(micro_p, 0);
            for (std::size_t i = m_start; i < m_end; ++i) {
                std::uint32_t pid = compute_partition_id(R_tmp[i].key, p);
                std::uint32_t micro_pid = (pid >> shift_1) & micro_mask; // Bit alti
                micro_hist[micro_pid]++;
            }

            std::vector<std::size_t> micro_offsets(micro_p, 0);
            std::size_t current_offset = m_start;
            for (std::uint32_t sub = 0; sub < micro_p; ++sub) {
                std::uint32_t final_pid = (sub << shift_1) | m; // Ricostruisce l'ID originale
                Rpart.begin[final_pid] = current_offset;
                micro_offsets[sub] = current_offset;
                current_offset += micro_hist[sub];
                Rpart.end[final_pid] = current_offset;
            }

            for (std::size_t i = m_start; i < m_end; ++i) {
                std::uint32_t pid = compute_partition_id(R_tmp[i].key, p);
                std::uint32_t micro_pid = (pid >> shift_1) & micro_mask;
                Rpart.data[micro_offsets[micro_pid]++] = R_tmp[i]; // Scrittura finale
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[3] = std::chrono::steady_clock::now();

        // ------------------------------------------------------------
        // FASE 3: RADIX PASS 1 - Tabella S
        // ------------------------------------------------------------
        std::size_t start_S = thread_id * chunk_S + std::min(static_cast<std::size_t>(thread_id), remainder_S);
        std::size_t end_S = start_S + chunk_S + (thread_id < remainder_S ? 1 : 0);

        auto& my_hist_S = local_hists_S_macro[thread_id];
        for (std::size_t i = start_S; i < end_S; ++i) {
            std::uint32_t pid = compute_partition_id(S[i].key, p);
            std::uint32_t macro_pid = pid & macro_mask;
            ++my_hist_S[macro_pid];
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[4] = std::chrono::steady_clock::now();

        if (thread_id == 0) {
            std::size_t current_offset = 0;
            for (std::uint32_t m = 0; m < macro_p; ++m) {
                macro_begin_S[m] = current_offset;
                for (unsigned int t = 0; t < num_threads; ++t){
                    local_offsets_S_macro[t][m] = current_offset;
                    current_offset += local_hists_S_macro[t][m];
                }
                macro_end_S[m] = current_offset;
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[5] = std::chrono::steady_clock::now();

        auto my_offsets_S = local_offsets_S_macro[thread_id];
        for (std::size_t i = start_S; i < end_S; ++i) {
            std::uint32_t pid = compute_partition_id(S[i].key, p);
            std::uint32_t macro_pid = pid & macro_mask;
            S_tmp[my_offsets_S[macro_pid]++] = S[i];
        }
        sync_point.arrive_and_wait();

        // ------------------------------------------------------------
        // FASE 4: RADIX PASS 2 - Tabella S
        // ------------------------------------------------------------
        for (std::size_t m = start_m; m < end_m; ++m) {
            std::size_t m_start = macro_begin_S[m];
            std::size_t m_end = macro_end_S[m];

            std::vector<std::size_t> micro_hist(micro_p, 0);
            for (std::size_t i = m_start; i < m_end; ++i) {
                std::uint32_t pid = compute_partition_id(S_tmp[i].key, p);
                std::uint32_t micro_pid = (pid >> shift_1) & micro_mask;
                micro_hist[micro_pid]++;
            }

            std::vector<std::size_t> micro_offsets(micro_p, 0);
            std::size_t current_offset = m_start;
            for (std::uint32_t sub = 0; sub < micro_p; ++sub) {
                std::uint32_t final_pid = (sub << shift_1) | m;
                Spart.begin[final_pid] = current_offset;
                micro_offsets[sub] = current_offset;
                current_offset += micro_hist[sub];
                Spart.end[final_pid] = current_offset;
            }

            for (std::size_t i = m_start; i < m_end; ++i) {
                std::uint32_t pid = compute_partition_id(S_tmp[i].key, p);
                std::uint32_t micro_pid = (pid >> shift_1) & micro_mask;
                Spart.data[micro_offsets[micro_pid]++] = S_tmp[i];
            }
        }

        sync_point.arrive_and_wait();
        if (thread_id == 0) t_pts[6] = std::chrono::steady_clock::now();


        // ------------------------------------------------------------
        // FASE 5: JOIN ADATTIVO (Invariato)
        // ------------------------------------------------------------
        JoinResult local_total{};
        std::size_t start_join = thread_id * chunk_p + std::min(static_cast<std::size_t>(thread_id), rem_p);
        std::size_t end_join = start_join + chunk_p + (thread_id < rem_p ? 1 : 0);
        
        std::vector<std::uint32_t> dense_counts;
        std::vector<std::uint64_t> sparse_keys;
        std::vector<std::uint32_t> sparse_counts;
        
        if (array_size <= 1000000) {
            dense_counts.resize(array_size, 0);
        } else {
            std::size_t max_elements = 0;
            for (unsigned int pid = start_join; pid < end_join; ++pid) {
                std::size_t current_elements = Rpart.end[pid] - Rpart.begin[pid];
                if (current_elements > max_elements) max_elements = current_elements;
            }
            std::size_t sparse_capacity = 1;
            while (sparse_capacity < max_elements * 3) sparse_capacity *= 2;

            sparse_keys.resize(sparse_capacity, std::numeric_limits<std::uint64_t>::max());
            sparse_counts.resize(sparse_capacity, 0);
        }

        for (unsigned int pid = start_join; pid < end_join; ++pid) {
            JoinResult local{};
            if (array_size <= 1000000) {
                local = join_one_partition(Rpart, Spart, pid, dense_counts, shift);
            } else {
                local = join_one_partition_sparse(Rpart, Spart, pid, sparse_keys, sparse_counts);
            }
            local_total.join_count += local.join_count;
            local_total.checksum1 += local.checksum1;
            local_total.checksum2 += local.checksum2;
        }

        thread_results[thread_id] = local_total;
    };

    // Creazione e join dei thread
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

    // Le stampe includono ora il tempo per ENTRAMBI i pass radix nel blocco "Scatter"
    std::cout << "----- Timing(seconds) -----\n";
    std::cout << "# elapsed time (Local_Histograms R): " << std::chrono::duration<double>(t_pts[1] - t_pts[0]).count() << " s\n";
    std::cout << "# elapsed time (Prefix_Sum R): "       << std::chrono::duration<double>(t_pts[2] - t_pts[1]).count() << " s\n";
    std::cout << "# elapsed time (Scatter R (2-Pass)): " << std::chrono::duration<double>(t_pts[3] - t_pts[2]).count() << " s\n";
    std::cout << "# elapsed time (Local_Histograms S): " << std::chrono::duration<double>(t_pts[4] - t_pts[3]).count() << " s\n";
    std::cout << "# elapsed time (Prefix_Sum S): "       << std::chrono::duration<double>(t_pts[5] - t_pts[4]).count() << " s\n";
    std::cout << "# elapsed time (Scatter S (2-Pass)): " << std::chrono::duration<double>(t_pts[6] - t_pts[5]).count() << " s\n";
    std::cout << "# elapsed time (Join): "               << std::chrono::duration<double>(Super_End - t_pts[6]).count() << " s\n";
    return total;
}





// ------------------------------------------------------------
// Verifier for very small inputs
// ------------------------------------------------------------
//
// This is useful only for debugging and correctness testing on tiny
// datasets. It checks all pairs directly, so its complexity is O(|R|*|S|).
//
static JoinResult naive_join_verifier(const std::vector<Record>& R,
                                      const std::vector<Record>& S) {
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

    // Deterministic generation.
    // We use two different seeds so that R and S are not identical.
    const auto R = generate_relation(NR, seed, max_key);
    const auto S = generate_relation(NS, seed ^ 0xdeadebdecdeedef1ULL, max_key);

    unsigned int num_threads;
    if (t == 0) {
        num_threads = std::thread::hardware_concurrency();
        if (num_threads == 0) num_threads = 4;
    } else {
        num_threads = static_cast<unsigned int>(t);
    }

    std::cout << "NR=" << NR << " NS=" << NS << " P=" << P
			  << " seed=" << seed
              << " [0, " << max_key << ")"
              << " Threads=" << num_threads << "\n";
    // Time only the join pipeline, not input generation.
    const auto t0 = std::chrono::steady_clock::now();
    const JoinResult result = partitioned_hash_join_parallel(R, S, P, num_threads, max_key);
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();


    std::cout << "join_count=" << result.join_count << "\n";
    std::cout << "checksum1=" << result.checksum1 << "\n";
    std::cout << "checksum2=" << result.checksum2 << "\n";

    std::cout << std::fixed << std::setprecision(6);
    std::cout << "time_sec=" << sec << "\n";

    //Tiny debug check, only for very small datasets
    if (NR <= 500 && NS <= 500) {
        const JoinResult naive = naive_join_verifier(R, S);
        std::cout << "naive_join_count=" << naive.join_count << "\n";
        std::cout << "naive_checksum1=" << naive.checksum1 << "\n";
        std::cout << "naive_checksum2=" << naive.checksum2 << "\n";
    }

    return 0;
}

