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
// Intentionally simple partition mapping
// ------------------------------------------------------------

static inline std::uint32_t compute_partition_id(std::uint64_t key, std::uint32_t p) {
    return static_cast<std::uint32_t>(key & static_cast<std::uint64_t>(p - 1U));
}

static std::vector<std::size_t> exclusive_prefix_sum(const std::vector<std::size_t>& hist) {
    std::vector<std::size_t> begin(hist.size(), 0);

    std::size_t running = 0;
    for (std::size_t p = 0; p < hist.size(); ++p) {
        begin[p] = running;
        running += hist[p];
    }
    return begin;
}


struct PartitionedRelation {
    std::vector<Record> data;
    std::vector<std::size_t> begin;
    std::vector<std::size_t> end;
};


// ------------------------------------------------------------
// Full partitioning pipeline (PARALLELA)
// ------------------------------------------------------------
static PartitionedRelation partition_relation_parallel(const std::vector<Record>& rel, std::uint32_t p, unsigned int num_threads) {
    std::size_t n = rel.size();
    

    // Istogrammi Locali (Parallelo) ---
    std::vector<std::vector<std::size_t>> local_hists(num_threads, std::vector<std::size_t>(p, 0));
    std::vector<std::thread> threads;
    std::size_t chunk = n / num_threads;
    std::size_t remainder = n % num_threads;

    //-------TIMER START (Local Histograms)-------
    TIMERSTART(Local_Histograms);
    //-------TIMER START (Local Histograms)-------
    auto hist_worker = [&, chunk, remainder](unsigned int thread_id) {
        
        std::size_t start = thread_id * chunk + std::min(static_cast<std::size_t>(thread_id), remainder);
        std::size_t end = start + chunk + (thread_id < remainder ? 1 : 0);

        auto& my_hist = local_hists[thread_id];
        for (std::size_t i = start; i < end; ++i) {
            const std::uint32_t pid = compute_partition_id(rel[i].key, p);
            ++my_hist[pid];
        }
    };

    for (unsigned int i = 0; i < num_threads; ++i) threads.emplace_back(hist_worker, i);
    for (auto& t : threads) t.join();
    //-------TIMER STOP (Local Histograms)-------
    TIMERSTOP(Local_Histograms);
    //-------TIMER STOP (Local Histograms)-------

    // Prefix Sum 2D (Sequenziale) ---
    //-------TIMER START (Prefix Sum)-------
    TIMERSTART(Prefix_Sum);
    //-------TIMER START (Prefix Sum)-------
    std::vector<std::size_t> global_hist(p, 0);
    for (unsigned int t = 0; t < num_threads; ++t) {
        for (std::uint32_t pid = 0; pid < p; ++pid) {
            global_hist[pid] += local_hists[t][pid];
        }
    }

    std::vector<std::size_t> global_begin = exclusive_prefix_sum(global_hist);
    std::vector<std::vector<std::size_t>> local_offsets(num_threads, std::vector<std::size_t>(p, 0));

    // Calcoliamo esattamente da dove ogni thread deve iniziare a scrivere per ogni partizione
    for (std::uint32_t pid = 0; pid < p; ++pid) {
        std::size_t current_offset = global_begin[pid];
        for (unsigned int t = 0; t < num_threads; ++t) {
            //coridnata
            local_offsets[t][pid] = current_offset;
            //quantità
            current_offset += local_hists[t][pid];
        }
    }
    //-------TIMER STOP (Prefix Sum)-------
    TIMERSTOP(Prefix_Sum);
    //-------TIMER STOP (Prefix Sum)-------

    // Scatter (Parallelo)
    //-------TIMER START (Scatter)-------
    TIMERSTART(Scatter);
    //-------TIMER START (Scatter)-------
    std::vector<Record> data(n);
    threads.clear(); 

    auto scatter_worker = [&, chunk, remainder](unsigned int thread_id) {
        std::size_t start = thread_id * chunk + std::min(static_cast<std::size_t>(thread_id), remainder);
        std::size_t end = start + chunk + (thread_id < remainder ? 1 : 0);
        
        auto my_offsets = local_offsets[thread_id];

        for (std::size_t i = start; i < end; ++i) {
            const std::uint32_t pid = compute_partition_id(rel[i].key, p);
            data[my_offsets[pid]++] = rel[i];
        }
    };

    for (unsigned int i = 0; i < num_threads; ++i) 
        threads.emplace_back(scatter_worker, i);

    for (auto& t : threads) 
        t.join();
    //-------TIMER STOP (Scatter)-------
    TIMERSTOP(Scatter);
    //-------TIMER STOP (Scatter)-------
    std::vector<std::size_t> end_offsets(p, 0);
    for (std::uint32_t pid = 0; pid < p; ++pid) {
        end_offsets[pid] = global_begin[pid] + global_hist[pid];
    }

    return PartitionedRelation{
        .data = std::move(data),
        .begin = global_begin,
        .end = end_offsets
    };
}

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
                                     std::vector<std::uint64_t>& table_keys,
                                     std::vector<std::uint32_t>& table_counts) {
    JoinResult result{};

    const std::size_t r_begin = Rpart.begin[pid];
    const std::size_t r_end = Rpart.end[pid];
    const std::size_t s_begin = Spart.begin[pid];
    const std::size_t s_end = Spart.end[pid];

    if (r_begin == r_end || s_begin == s_end) {
        return result;
    }

    // Inizializziamo una Flat Hash Table (Open Addressing + Linear Probing)
    // La dimensione (capacity) deve essere una potenza di 2 e almeno il doppio 
    // del numero degli elementi per garantire un load factor < 0.5 ed evitare loop infiniti.
    std::size_t capacity = 1;
    std::size_t num_elements = r_end - r_begin;
    while (capacity < num_elements * 2) capacity *= 2;
    std::size_t mask = capacity - 1;

    const std::uint64_t EMPTY = std::numeric_limits<std::uint64_t>::max();
    // 1. Controlliamo se i vettori sono grandi abbastanza. 
    // Se non lo sono, li allarghiamo.
    if (table_keys.size() < capacity) {
        table_keys.resize(capacity);
        table_counts.resize(capacity);
    }

    // 2. Puliamo SOLO la porzione di vettore che ci serve per questa partizione.
    // Invece di distruggere e ricreare il vettore, lo "resettiamo" velocemente.
    std::fill(table_keys.begin(), table_keys.begin() + capacity, EMPTY);
    std::fill(table_counts.begin(), table_counts.begin() + capacity, 0);
    
    for (std::size_t i = r_begin; i < r_end; ++i) {
        const std::uint64_t k = Rpart.data[i].key;
        std::size_t idx = splitmix64(k) & mask;

        //cerca uno slot vuoto oppure la stessa chiave se già esiste
        while (table_keys[idx] != EMPTY && table_keys[idx] != k) {
            idx = (idx + 1) & mask;
        }
        if (table_keys[idx] == EMPTY) {
            table_keys[idx] = k;
        }
        table_counts[idx]++;
    }

    for (std::size_t i = s_begin; i < s_end; ++i) {
        const std::uint64_t k = Spart.data[i].key;
        std::uint64_t hash_k = splitmix64(k);
        std::size_t idx = hash_k & mask;

        while (table_keys[idx] != EMPTY) {
            if (table_keys[idx] == k) {
                const std::uint64_t multiplicity = table_counts[idx];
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
                                                 std::uint32_t p, unsigned int num_threads) {
    num_threads = std::min(num_threads, p);

    const PartitionedRelation Rpart = partition_relation_parallel(R, p, num_threads);
    const PartitionedRelation Spart = partition_relation_parallel(S, p, num_threads);
    unsigned int chunk = p / num_threads;
    unsigned int remainder = p % num_threads;
    std::vector<std::thread> threads;
    std::vector<JoinResult> thread_results(num_threads);

    // 2. Definizione del Worker
    //-------TIMER START (Join)-------
    TIMERSTART(Join);
    //-------TIMER START (Join)-------
    auto worker = [&, chunk, remainder](unsigned int thread_id) {      
        unsigned int start = thread_id * chunk + std::min(thread_id, remainder);
        unsigned int end = start + chunk + (thread_id < remainder ? 1 : 0);

        JoinResult local_total{};
        std::vector<std::uint64_t> my_table_keys;
        std::vector<std::uint32_t> my_table_counts;

        for (unsigned int pid = start; pid < end; ++pid) {
            
            const JoinResult local = join_one_partition(Rpart, Spart, pid, my_table_keys, my_table_counts);
            local_total.join_count += local.join_count;
            local_total.checksum1 += local.checksum1;
            local_total.checksum2 += local.checksum2;
        }

        // Salvataggio nel vettore dei risultati parziali
        thread_results[thread_id] = local_total;
    };
  
    // 3. Lancio dei thread
    for (unsigned int i = 0; i < num_threads; ++i) {
        threads.emplace_back(worker, i);
    }

    // 4. Sincronizzazione (Join)
    for (auto& t : threads) {
        t.join();
    }
    
    // 5. Riduzione finale (Somma dei risultati parziali)
    JoinResult total{};
    for (const auto& tr : thread_results) {
        total.join_count += tr.join_count;
        total.checksum1 += tr.checksum1;
        total.checksum2 += tr.checksum2;
    }
    //-------TIMER STOP (Join)-------
    TIMERSTOP(Join);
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
    std::cout << "Threads=" << num_threads << "\n";
    // Time only the join pipeline, not input generation.
    const auto t0 = std::chrono::steady_clock::now();
    const JoinResult result = partitioned_hash_join_parallel(R, S, P, num_threads);
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();

    std::cout << "NR=" << NR << " NS=" << NS << " P=" << P
			  << " seed=" << seed
              << " [0, " << max_key << ")\n";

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