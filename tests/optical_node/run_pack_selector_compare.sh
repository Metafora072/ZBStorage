#!/usr/bin/env bash
# 独立运行选批对照。可设置 BENCH_CPU 绑定单个逻辑 CPU，REPEATS 指定计时次数。
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out="$here/../../build/pack_selector_compare"
mkdir -p "$out"
cd "$out"
"${CXX:-c++}" -std=c++17 -O2 -Wall -Wextra -Wpedantic "$here/pack_selector_compare.cpp" -o compare
run=(./compare)
if [[ -n ${BENCH_CPU:-} ]]; then run=(taskset -c "$BENCH_CPU" ./compare); fi
"${run[@]}" --check 2>&1 | tee checks.txt
"${run[@]}" --repeat "${REPEATS:-8}" | tee results.csv

# 峰值 RSS 包含同一份输入、算法工作区及结果。每个样本使用全新进程，避免相互影响。
printf 'profile,candidates,mode,run,peak_rss_kib\n' > memory.csv
while IFS=, read -r profile n rest; do
    if [[ $profile == profile ]]; then continue; fi
    for trial in 1 2 3; do
        for mode in current simple; do
            /usr/bin/time -a -o memory.csv -f "$profile,$n,$mode,$trial,%M" \
                "${run[@]}" --one "$mode" "$profile" "$n" >/dev/null
        done
    done
done < results.csv
echo "计时结果和峰值内存已写入 $PWD/results.csv 和 $PWD/memory.csv" >&2
