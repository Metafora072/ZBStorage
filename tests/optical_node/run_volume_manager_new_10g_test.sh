#!/usr/bin/env bash
# Linux，依赖 C++17、libzstd-dev、GNU time 和 timeout。
# cache 和 slices 用小样本检查缓存、分片目录及区间读取，mixed / cross 测试混装和跨卷续读。
# chunked / bulk 使用同一组 320 个 32 MiB 文件，每批分别提交 8 个 / 320 个。
# 默认覆盖一次提交 10 GiB 的 bulk，显式指定 chunked 可与调用方拆批对比。
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
src="$here/../../src/data_node/optical_node/optical_node_manager/VolumeManagerNew"
# 可选本地依赖目录，提供 include/zstd.h 和 lib/libzstd.so，未提供时使用系统开发包。
deps="$here/../../build/volume_manager_new_deps"
if (( $# == 0 )); then set -- cache slices mixed cross bulk; fi
large=0
for scenario in "$@"; do
    case "$scenario" in
        cache|slices) ;;
        mixed|cross|chunked|bulk) large=1 ;;
        *) echo "usage: $0 [cache|slices|mixed|cross|chunked|bulk] ..." >&2; exit 2 ;;
    esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/vmnew-10g.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
if (( large && $(df -Pk "$work" | awk 'END {print $4}') < 32 * 1024 * 1024 )); then
    echo "测试需要至少 32 GiB 可用磁盘空间，可通过 TMPDIR 指定目录" >&2
    exit 1
fi

"${CXX:-c++}" -std=c++17 -O2 -pthread -I"$src" -isystem "$deps/include" \
    "$here/volume_manager_new_10g_test.cpp" "$src"/*.cpp -L"$deps/lib" -lzstd -o "$work/driver"

for scenario in "$@"; do
    echo "=== $scenario ==="
    mkdir -p "$work/run"/{input,read,tmp}
    (
        cd "$work/run"
        if [[ "$scenario" == cache || "$scenario" == slices ]]; then
            timeout 120s ../driver "$scenario"
            exit 0
        fi
        ../driver "$scenario" generate
        # 两个全新进程分别测 Linux 峰值 RSS，避免造数、比对以及写侧缓存影响读侧。
        for phase in pack read; do
            timeout 900s /usr/bin/time -f "$phase peak_rss_KiB=%M elapsed_s=%e" \
                ../driver "$scenario" "$phase"
        done
        timeout 900s ../driver "$scenario" verify
    )
    rm -rf -- "$work/run"
done
