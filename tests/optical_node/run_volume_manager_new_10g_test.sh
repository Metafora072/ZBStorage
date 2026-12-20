#!/usr/bin/env bash
# Linux，依赖 C++17、libzstd-dev、zlib1g-dev、GNU time 和 timeout。
# metadata 检查 V4 二进制归档、长度校验和取号失败重试。
# async 检查异步回调、限并发调度、跨卷续读、取消与交接。
# cache 和 slices 用小样本检查读写池隔离、写缓存、分片目录及区间读取，mixed / cross 测试混装和跨卷续读。
# chunked / bulk 使用同一组 32 MiB 文件，分别按 8 个一批和一次提交全部文件测试。
# small 一次提交一卷的 1 MiB 小文件。
# --volume-mib 100 使用 100 MiB 单卷容量，按 10 GiB 基准缩放。保留旧的十进制 --volume-mb。
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
src="$here/../../src/data_node/optical_node/optical_node_manager/volume_manager"
# 可选本地依赖目录，提供 include/zstd.h 和 lib/libzstd.so，未提供时使用系统开发包。
deps="$here/../../build/volume_manager_new_deps"

usage() {
    echo "usage: $0 [--volume-gib 1|10 | --volume-mib 100 | --volume-mb 100] [metadata|async|cache|slices|mixed|cross|chunked|bulk|small] ..." >&2
    exit 2
}
profile=10
if [[ ${1:-} == --volume-gib ]]; then
    [[ ${2:-} == 1 || ${2:-} == 10 ]] || usage
    profile=$2
    shift 2
elif [[ ${1:-} == --volume-mib || ${1:-} == --volume-mb ]]; then
    [[ ${2:-} == 100 ]] || usage
    if [[ $1 == --volume-mib ]]; then profile=100MiB; else profile=100MB; fi
    shift 2
fi
if (( $# == 0 )); then
    if [[ $profile == 100M* ]]; then set -- async mixed cross chunked bulk small
    else set -- metadata async cache slices mixed cross bulk
    fi
fi
large=0
for scenario in "$@"; do
    case "$scenario" in
        metadata|async|cache|slices) ;;
        mixed|cross|chunked|bulk|small) large=1 ;;
        *) usage ;;
    esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/vmnew-${profile}.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
if [[ $profile == 100M* ]]; then required_gib=2
else required_gib=$((3 * profile + 2))
fi
if (( large && $(df -Pk "$work" | awk 'END {print $4}') < required_gib * 1024 * 1024 )); then
    echo "测试需要至少 $required_gib GiB 可用磁盘空间，可通过 TMPDIR 指定目录" >&2
    exit 1
fi

"${CXX:-c++}" -std=c++17 -O2 -pthread -I"$src" -isystem "$deps/include" \
    "$here/volume_manager_new_10g_test.cpp" "$src"/*.cpp -Wl,--wrap=pread -L"$deps/lib" -lzstd -lz -o "$work/driver"

for scenario in "$@"; do
    echo "=== $scenario ==="
    mkdir -p "$work/run"/{input,read,tmp}
    (
        cd "$work/run"
        if [[ $scenario == async && $profile == 100M* ]]; then
            timeout 180s ../driver async "$profile"
            exit 0
        fi
        if [[ "$scenario" == metadata || "$scenario" == async || "$scenario" == cache || "$scenario" == slices ]]; then
            timeout 120s ../driver "$scenario"
            exit 0
        fi
        ../driver "$scenario" generate "$profile"
        # 打包、模拟光盘节点拼接、登记读回分进程计时，拼接不计入管理器写入。
        for phase in pack assemble read; do
            timeout 900s /usr/bin/time -f "$phase peak_rss_KiB=%M elapsed_s=%e" \
                ../driver "$scenario" "$phase" "$profile"
        done
        timeout 900s ../driver "$scenario" verify "$profile"
    )
    rm -rf -- "$work/run"
done
