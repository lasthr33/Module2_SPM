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

# Fissiamo un MaxKey "Sparso" per stressare bene il sistema
REAL_MAX_KEY=50000000000 #50miliardi

# ---------------------------------------------------------
# TEST 1: STRONG SCALABILITY
# # ---------------------------------------------------------
echo -e "\n---> TEST 1: Strong Scalability (MaxKey=$REAL_MAX_KEY)..."
FILE_T1="test1_strong.csv"
echo "P,Dense,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T1
NR=100000000 #100milioni
NS=100000000

for p in 1024 8192 16384 65536; do
    echo " Analizzando P = $p ..."
    for t in 1 2 4 8 16 32; do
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
            OUTPUT=$($EXEC -nr $NR -ns $NS -seed $SEED -max-key $REAL_MAX_KEY -p $p -t $t -verify)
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
        echo "$p,$t,$DENSE,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T1
        echo "Mediana: $MEDIAN s, Dense: $DENSE, Join: $JOIN_T s"
    done
done

# ---------------------------------------------------------
# TEST 2: WEAK SCALABILITY (P scala insieme ai Thread)
# ---------------------------------------------------------
echo -e "\n---> TEST 2: Weak Scalability (MaxKey=$REAL_MAX_KEY)..."
FILE_T2="test2_weak.csv"
echo "P,Threads,Dense,Hist_R,PrefSum_R,Scatter_R,Hist_S,PrefSum_S,Scatter_S,Join,Median_Sec,StdDev_Sec" > $FILE_T2

for t in 1 2 4 8 16 32; do
    RECORDS=$((10000000 * t))
    P=$((1024 * t)) # Formula corretta: 1024, 2048, 4096, ecc.
    echo -n "  Thread: $t (Rec: $RECORDS, P: $P) ... "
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
        OUTPUT=$($EXEC -nr $RECORDS -ns $RECORDS -seed $SEED -max-key $REAL_MAX_KEY -p $P -t $t -verify)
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
    echo "$P,$t,$DENSE,$HIST_R,$PREFSUM_R,$SCATTER_R,$HIST_S,$PREFSUM_S,$SCATTER_S,$JOIN_T,$MEDIAN,$STDDEV" >> $FILE_T2
    echo "Mediana: $MEDIAN s, Dense: $DENSE, Join: $JOIN_T s"
done

# ---------------------------------------------------------
# TEST 3: ADATTIVO (Il test per l'if Denso vs Sparso)
# ---------------------------------------------------------
echo -e "\n---> TEST 3: Adaptive Join (Dense vs Sparse)..."
FILE_T3="test3_adaptive_hash_vs_vector.csv"
echo "P,Threads,N,Max_Key,Strategy,Median_Sec,StdDev_Sec" > $FILE_T3

P_TEST=8192
T_TEST=32
EXEC="./hashjoin_adaptive_test" # Versione con if per Dense vs Sparse
# Test con array denso (attiverà il vettore diretto)
echo -n "  Test Denso (MaxKey = 5 Milioni) ... "
TIMES=""
for r in $(seq 1 $RUNS); do
    OUTPUT=$($EXEC -nr 100000000 -ns 100000000 -seed $SEED -max-key 5000000 -p $P_TEST -t $T_TEST -use-dense)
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
echo "$P_TEST,$T_TEST,100000000,5000000,Dense,$MEDIAN,$STDDEV, Hist_R:$HIST_R, PrefSum_R:$PREFSUM_R, Scatter_R:$SCATTER_R, Hist_S:$HIST_S, PrefSum_S:$PREFSUM_S, Scatter_S:$SCATTER_S, Join_T:$JOIN_T" >> $FILE_T3
echo "Mediana: $MEDIAN s, Dense: $DENSE"
#---------------------------------------------------
# Test con array iper-sparso (ma usando il vettore diretto)
#----------------------------------------------
echo "  Test Intermedio (MaxKey = 500 Miliardi) ... "
for r in $(seq 1 $RUNS); do
    OUTPUT=$($EXEC -nr 100000000 -ns 100000000 -seed $SEED -max-key 500000000000 -p $P_TEST -t $T_TEST -use-dense)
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
echo "$P_TEST,$T_TEST,100000000,500000000000,Dense,$MEDIAN,$STDDEV, Hist_R:$HIST_R, PrefSum_R:$PREFSUM_R, Scatter_R:$SCATTER_R, Hist_S:$HIST_S, PrefSum_S:$PREFSUM_S, Scatter_S:$SCATTER_S, Join_T:$JOIN_T" >> $FILE_T3
echo "Mediana: $MEDIAN s, Dense: $DENSE"

# Test con array iper-sparso (attiverà la Hash Table)
echo -n "  Test Sparso (MaxKey = 500 Miliardi) ... "
TIMES=""
for r in $(seq 1 $RUNS); do
    OUTPUT=$($EXEC -nr 100000000 -ns 100000000 -seed $SEED -max-key 500000000000 -p $P_TEST -t $T_TEST )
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
echo "$P_TEST,$T_TEST,100000000,500000000000,Sparse,$MEDIAN,$STDDEV, Hist_R:$HIST_R, PrefSum_R:$PREFSUM_R, Scatter_R:$SCATTER_R, Hist_S:$HIST_S, PrefSum_S:$PREFSUM_S, Scatter_S:$SCATTER_S, Join_T:$JOIN_T" >> $FILE_T3
echo "Mediana: $MEDIAN s, Dense: $DENSE"
#---------------------------------------------------
# Test con array denso (ma usando hash table)
#----------------------------------------------
echo "  Test Intermedio (MaxKey = 5 milioni) ... "
for r in $(seq 1 $RUNS); do
    OUTPUT=$($EXEC -nr 100000000 -ns 100000000 -seed $SEED -max-key 5000000 -p $P_TEST -t $T_TEST )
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
echo "$P_TEST,$T_TEST,100000000,5000000,Dense,$MEDIAN,$STDDEV, Hist_R:$HIST_R, PrefSum_R:$PREFSUM_R, Scatter_R:$SCATTER_R, Hist_S:$HIST_S, PrefSum_S:$PREFSUM_S, Scatter_S:$SCATTER_S, Join_T:$JOIN_T" >> $FILE_T3
echo "Mediana: $MEDIAN s, Dense: $DENSE"
echo "=========================================================="
echo " Benchmark Completato!"
echo "=========================================================="
