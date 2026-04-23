#!/bin/bash

EXEC="./hashjoin_par"
SEED=42
RUNS=20

# Funzione AWK per calcolare Mediana e Deviazione Standard (lasciata invariata)
calc_stats() {
    echo "$@" | awk '{
        for(i=1; i<=NF; i++) { val[i] = $i; sum += $i; }
        n = NF; mean = sum / n;
        sum_sq_diff = 0;
        for(i=1; i<=n; i++) sum_sq_diff += (val[i] - mean)^2;
        stddev = sqrt(sum_sq_diff / n);
        for(i=1; i<=n; i++) {
            for(j=i+1; j<=n; j++) {
                if(val[i] > val[j]) { t = val[i]; val[i] = val[j]; val[j] = t; }
            }
        }
        median = (n % 2 == 1) ? val[(n+1)/2] : (val[n/2] + val[(n/2)+1]) / 2.0;
        printf "%.6f %.6f\n", median, stddev;
    }'
}


REAL_MAX_KEY=50000000000 

# ---------------------------------------------------------
# TEST 1: SPEEDUP PARALLELO
# # ---------------------------------------------------------
echo -e "\n---> TEST 1: speedup..."
FILE_T1="speedup_par_sparse.csv"
echo "P,T,N,MAX_KEY,SEED,Dense,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T1
N=100000000 #100milioni

for p in 1024 8192 16384 65536; do
    echo " Analizzando P = $p ..."
    for t in 8 16 32; do
        echo -n "    Thread: $t ... "

        TIMES=""
        DENSE=""
        HIST_R="" 
        PREFSUM_R="" 
        SCATTER_R=""
        HIST_S="" 
        PREFSUM_S="" 
        SCATTER_S=""
        JOIN_T=""
        for r in $(seq 1 $RUNS); do
            OUTPUT=$($EXEC -nr $N -ns $N -seed $SEED -max-key $REAL_MAX_KEY -p $p -t $t)
            TIME=$(echo "$OUTPUT" | grep "^time_sec=" | cut -d'=' -f2)
            DENSE=$(echo "$OUTPUT" | grep "^use_dense=" | cut -d'=' -f2)
            HIST_R=$(echo "$OUTPUT"    | grep "Local_Histograms R" | awk '{print $(NF-1)}')
            PREFSUM_R=$(echo "$OUTPUT" | grep "Prefix_Sum R"       | awk '{print $(NF-1)}')
            SCATTER_R=$(echo "$OUTPUT" | grep "Scatter R"          | awk '{print $(NF-1)}')
            HIST_S=$(echo "$OUTPUT"    | grep "Local_Histograms S" | awk '{print $(NF-1)}')
            PREFSUM_S=$(echo "$OUTPUT" | grep "Prefix_Sum S"       | awk '{print $(NF-1)}')
            SCATTER_S=$(echo "$OUTPUT" | grep "Scatter S"          | awk '{print $(NF-1)}')
            JOIN_T=$(echo "$OUTPUT"    | grep "elapsed time (Join)"| awk '{print $(NF-1)}')
            TIMES="$TIMES $TIME"
        done
        STATS=$(calc_stats $TIMES)
        
        MEDIAN=$(echo $STATS | awk '{print $1}')
        STDDEV=$(echo $STATS | awk '{print $2}')
        echo "$p,$t,$N,$REAL_MAX_KEY,$SEED,$DENSE,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T1
        echo "Mediana: $MEDIAN s, Dense: $DENSE, Join: $JOIN_T s"
    done
done

# ---------------------------------------------------------
# TEST 1: SPEEDUP SEQUENZIALE
# # ---------------------------------------------------------
echo -e "\n---> TEST 1: speedup..."
EXEC="./hashjoin_seq"
FILE_T1="speedup_seq_sparse.csv"
echo "P,N,MAX_KEY,SEED,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T1
for p in 1024 8192 16384 65536; do
    echo " Analizzando P = $p ..."
    TIMES=""
    DENSE=""
    HIST_R="" 
    PREFSUM_R="" 
    SCATTER_R=""
    HIST_S="" 
    PREFSUM_S="" 
    SCATTER_S=""
    JOIN_T=""
    for r in $(seq 1 $RUNS); do
        OUTPUT=$($EXEC -nr $N -ns $N -seed $SEED -max-key $REAL_MAX_KEY -p $p)
        TIME=$(echo "$OUTPUT" | grep "^time_sec=" | cut -d'=' -f2)
        HIST_R=$(echo "$OUTPUT"    | grep "Local_Histograms R" | awk '{print $(NF-1)}')
        PREFSUM_R=$(echo "$OUTPUT" | grep "Prefix_Sum R"       | awk '{print $(NF-1)}')
        SCATTER_R=$(echo "$OUTPUT" | grep "Scatter R"          | awk '{print $(NF-1)}')
        HIST_S=$(echo "$OUTPUT"    | grep "Local_Histograms S" | awk '{print $(NF-1)}')
        PREFSUM_S=$(echo "$OUTPUT" | grep "Prefix_Sum S"       | awk '{print $(NF-1)}')
        SCATTER_S=$(echo "$OUTPUT" | grep "Scatter S"          | awk '{print $(NF-1)}')
        JOIN_T=$(echo "$OUTPUT"    | grep "elapsed time (Join)"| awk '{print $(NF-1)}')
        TIMES="$TIMES $TIME"
    done
    STATS=$(calc_stats $TIMES)
        
    MEDIAN=$(echo $STATS | awk '{print $1}')
    STDDEV=$(echo $STATS | awk '{print $2}')
    echo "$p,$N,$REAL_MAX_KEY,$SEED,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T1
    echo "Mediana: $MEDIAN s, Deviazione Standard: $STDDEV s"
    
done
# ----------------




# ---------------------------------------------------------
# TEST 1: SPEEDUP PARALLELO
# # ---------------------------------------------------------
echo -e "\n---> TEST 1: speedup..."
FILE_T1="speedup_par_dense.csv"
echo "P,T,N,MAX_KEY,SEED,Dense,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T1
N=100000000 #100milioni
REAL_MAX_KEY=5000000
for p in 1024 8192 16384 65536; do
    echo " Analizzando P = $p ..."
    for t in 8 16 32; do
        echo -n "    Thread: $t ... "

        TIMES=""
        DENSE=""
        HIST_R="" 
        PREFSUM_R="" 
        SCATTER_R=""
        HIST_S="" 
        PREFSUM_S="" 
        SCATTER_S=""
        JOIN_T=""
        for r in $(seq 1 $RUNS); do
            OUTPUT=$($EXEC -nr $N -ns $N -seed $SEED -max-key $REAL_MAX_KEY -p $p -t $t)
            TIME=$(echo "$OUTPUT" | grep "^time_sec=" | cut -d'=' -f2)
            DENSE=$(echo "$OUTPUT" | grep "^use_dense=" | cut -d'=' -f2)
            HIST_R=$(echo "$OUTPUT"    | grep "Local_Histograms R" | awk '{print $(NF-1)}')
            PREFSUM_R=$(echo "$OUTPUT" | grep "Prefix_Sum R"       | awk '{print $(NF-1)}')
            SCATTER_R=$(echo "$OUTPUT" | grep "Scatter R"          | awk '{print $(NF-1)}')
            HIST_S=$(echo "$OUTPUT"    | grep "Local_Histograms S" | awk '{print $(NF-1)}')
            PREFSUM_S=$(echo "$OUTPUT" | grep "Prefix_Sum S"       | awk '{print $(NF-1)}')
            SCATTER_S=$(echo "$OUTPUT" | grep "Scatter S"          | awk '{print $(NF-1)}')
            JOIN_T=$(echo "$OUTPUT"    | grep "elapsed time (Join)"| awk '{print $(NF-1)}')
            TIMES="$TIMES $TIME"
        done
        STATS=$(calc_stats $TIMES)
        
        MEDIAN=$(echo $STATS | awk '{print $1}')
        STDDEV=$(echo $STATS | awk '{print $2}')
        echo "$p,$t,$N,$REAL_MAX_KEY,$SEED,$DENSE,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T1
        echo "Mediana: $MEDIAN s, Dense: $DENSE, Join: $JOIN_T s"
    done
done

# ---------------------------------------------------------
# TEST 1: SPEEDUP SEQUENZIALE
# # ---------------------------------------------------------
echo -e "\n---> TEST 1: speedup..."
EXEC="./hashjoin_seq"
FILE_T1="speedup_seq_dense.csv"
echo "P,N,MAX_KEY,SEED,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T1
for p in 1024 8192 16384 65536; do
    echo " Analizzando P = $p ..."
    TIMES=""
    DENSE=""
    HIST_R="" 
    PREFSUM_R="" 
    SCATTER_R=""
    HIST_S="" 
    PREFSUM_S="" 
    SCATTER_S=""
    JOIN_T=""
    for r in $(seq 1 $RUNS); do
        OUTPUT=$($EXEC -nr $N -ns $N -seed $SEED -max-key $REAL_MAX_KEY -p $p)
        TIME=$(echo "$OUTPUT" | grep "^time_sec=" | cut -d'=' -f2)
        HIST_R=$(echo "$OUTPUT"    | grep "Local_Histograms R" | awk '{print $(NF-1)}')
        PREFSUM_R=$(echo "$OUTPUT" | grep "Prefix_Sum R"       | awk '{print $(NF-1)}')
        SCATTER_R=$(echo "$OUTPUT" | grep "Scatter R"          | awk '{print $(NF-1)}')
        HIST_S=$(echo "$OUTPUT"    | grep "Local_Histograms S" | awk '{print $(NF-1)}')
        PREFSUM_S=$(echo "$OUTPUT" | grep "Prefix_Sum S"       | awk '{print $(NF-1)}')
        SCATTER_S=$(echo "$OUTPUT" | grep "Scatter S"          | awk '{print $(NF-1)}')
        JOIN_T=$(echo "$OUTPUT"    | grep "elapsed time (Join)"| awk '{print $(NF-1)}')
        TIMES="$TIMES $TIME"
    done
    STATS=$(calc_stats $TIMES)
        
    MEDIAN=$(echo $STATS | awk '{print $1}')
    STDDEV=$(echo $STATS | awk '{print $2}')
    echo "$p,$N,$REAL_MAX_KEY,$SEED,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T1
    echo "Mediana: $MEDIAN s, Deviazione Standard: $STDDEV s"
    
done
# ----------------