#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""为光存储节点归档集成测试生成语料（仅使用 Python 标准库）。

本脚本不再依赖外部 jpg 语料，而是**直接合成高熵文件**：文件主体为确定性伪随机
字节（近似不可压缩），尾部混入约 (1 - 目标压缩比) 的可压缩填充，使 zlib level 9
的实测压缩比稳定落在目标值（默认 0.97）附近。这样既去掉了对 ~/WR/testWrite 的
依赖，又能让「每卷 10 个 1 MiB 文件」的封装分组保持稳定。

本脚本模拟 real node 的文件布局，用 zlib 压缩长度估算语料分组。
目标压缩比 0.97 时，10 个 1 MiB 文件合计约 9.7 MiB，再加一个就超过 10 MiB。
该估算仅用于检查测试语料，实际卷管理器使用 Zstd 和独立的选批策略。
"""

import argparse
import os
import random
import sys
import zlib

# 被测节点的单卷容量
VOLUME_SIZE = 10 * 1024 * 1024

# 目标压缩比（压缩后 / 原始）。0.97 使每卷恰好装 10 个 1 MiB 文件。
DEFAULT_TARGET_RATIO = 0.97


def build_high_entropy_content(size: int, seed: int, target_ratio: float) -> bytes:
    """生成大小固定、zlib(level 9) 压缩比受控为 ~target_ratio 的确定性内容。

    构成：
      - 前 (target_ratio * size) 字节为确定性伪随机字节（deflate 无法找到匹配，
        近似原样存储，贡献 target_ratio 的压缩比）；
      - 其余字节为一段可压缩填充（同一字节的连续重复，deflate 可压到近乎 0）。
    因此整体压缩后大小 ≈ target_ratio * size，压缩比 ≈ target_ratio。
    """
    if size < 0:
        raise ValueError("size 不能为负")
    random_bytes = int(size * target_ratio)
    if random_bytes > size:
        random_bytes = size
    rnd = random.Random(seed)
    body = rnd.randbytes(random_bytes)
    filler_byte = bytes([(seed * 131 + 17) & 0xFF])
    filler = filler_byte * (size - random_bytes)
    return body + filler


def predict_plan_and_write(args, write_corpus: bool):
    """按文件顺序估算容量分组，产出计划与统计。

    返回 (plan, raw_total, comp_total, single_ratio)：
      plan        每个元素是一卷的 inode 列表（按打包顺序）
      raw_total   原始总字节
      comp_total  压缩后总字节
      single_ratio 首个文件的实测压缩率
    """
    file_size = args.file_size_mb * 1024 * 1024
    unit = args.object_unit_kib * 1024
    total_files = args.volumes * args.files_per_volume
    object_dir = os.path.join(args.out_dir, "real-1", "disk0") if write_corpus else None
    if write_corpus:
        os.makedirs(object_dir, exist_ok=True)
        manifest_lines = []

    pending = 0
    group = []
    plan = []
    raw_total = 0
    comp_total = 0
    single_ratio = None

    for f in range(total_files):
        inode_id = args.inode_base + f
        content = build_high_entropy_content(file_size, args.seed + f, args.target_ratio)

        compressed = zlib.compress(content, 9)
        c = len(compressed)
        raw_total += len(content)
        comp_total += c
        if single_ratio is None:
            single_ratio = c / float(len(content))

        if c > VOLUME_SIZE:
            print(
                "[error] inode %d 压缩后 %d 字节超过卷大小 %d 字节"
                % (inode_id, c, VOLUME_SIZE),
                file=sys.stderr,
            )
            sys.exit(1)

        if write_corpus:
            # 切分为 object_unit_kib 大小的分片，末片为余数
            object_count = (len(content) + unit - 1) // unit
            for i in range(object_count):
                obj_path = os.path.join(
                    object_dir, "obj-%d-%d.dat" % (inode_id, i)
                )
                with open(obj_path, "wb") as fp:
                    fp.write(content[i * unit:min(len(content), (i + 1) * unit)])
            volume_index = f // args.files_per_volume
            manifest_lines.append(
                "\t".join(
                    [
                        str(inode_id),
                        str(len(content)),
                        str(unit),
                        str(object_count),
                        "real-1",
                        "disk0",
                        str(volume_index),
                        os.path.abspath(object_dir),
                    ]
                )
            )

        if pending + c > VOLUME_SIZE:
            plan.append(group)
            group = []
            pending = 0
        group.append(inode_id)
        pending += c

    if group:
        plan.append(group)

    if write_corpus:
        with open(os.path.join(args.out_dir, "manifest.tsv"), "w",
                  encoding="utf-8") as fp:
            fp.write("\n".join(manifest_lines) + "\n")
        with open(os.path.join(args.out_dir, "expected_pack_plan.tsv"), "w",
                  encoding="utf-8") as fp:
            lines = []
            for vi, g in enumerate(plan):
                lines.append(
                    "%d\t%d\t%s" % (vi, len(g), ",".join(str(x) for x in g))
                )
            fp.write("\n".join(lines) + "\n")

    return plan, raw_total, comp_total, single_ratio


def check_plan(plan, args, ratio):
    """校验计划是否为 volumes 卷、每卷 files_per_volume 个文件。"""
    ok = len(plan) == args.volumes and all(
        len(g) == args.files_per_volume for g in plan
    )
    if not ok:
        print(
            "[error] 预测打包计划与参数不一致（参数已漂移）：期望 %d 卷、每卷 %d 个文件，"
            "实际得到 %d 卷，各卷大小=%s，实测压缩率=%.6f"
            % (
                args.volumes,
                args.files_per_volume,
                len(plan),
                [len(g) for g in plan],
                ratio,
            ),
            file=sys.stderr,
        )
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        description="生成光存储节点归档集成测试语料（合成高熵文件，模拟 real node 磁盘）"
    )
    parser.add_argument("--out-dir", default=None,
                        help="输出目录（--selftest 时可省略）")
    parser.add_argument("--volumes", type=int, default=26, help="卷数量")
    parser.add_argument("--files-per-volume", type=int, default=10,
                        help="每卷文件数（1 MiB × 10，压缩比 0.97 时压缩后 ≈ 9.7 MiB）")
    parser.add_argument("--file-size-mb", type=int, default=1,
                        help="每个归档文件大小(MiB)")
    parser.add_argument("--object-unit-kib", type=int, default=256,
                        help="对象分片大小(KiB)；默认 256 KiB，1 MiB 文件 → 4 片"
                             "（覆盖下载侧的多分片重组）")
    parser.add_argument("--inode-base", type=int, default=1000,
                        help="起始 inode 号")
    parser.add_argument("--seed", type=int, default=20260925,
                        help="确定性随机种子（每个文件用 seed+f 洗牌）")
    parser.add_argument("--target-ratio", type=float, default=DEFAULT_TARGET_RATIO,
                        help="目标压缩比（压缩后 / 原始），默认 %.2f" % DEFAULT_TARGET_RATIO)
    parser.add_argument("--selftest", action="store_true",
                        help="只打印压缩率与预测分组，不落盘")
    args = parser.parse_args()

    if not args.selftest and not args.out_dir:
        parser.error("--out-dir 为必填（除 --selftest 外）")

    print("[info] 合成高熵语料：目标压缩比=%.4f（随机主体 %d%% + 可压缩填充 %d%%）"
          % (args.target_ratio, round(args.target_ratio * 100),
             round((1 - args.target_ratio) * 100)))
    print(
        "[info] volume_size=%d 字节；单文件=%d 字节"
        % (VOLUME_SIZE, args.file_size_mb * 1024 * 1024)
    )

    plan, raw_total, comp_total, single_ratio = predict_plan_and_write(
        args, write_corpus=not args.selftest
    )
    ratio = comp_total / float(raw_total)
    check_plan(plan, args, ratio)

    print("[info] 单文件实测压缩率=%.6f" % single_ratio)
    print(
        "[info] 合计原始=%d 字节 压缩后=%d 字节 实测压缩率=%.6f"
        % (raw_total, comp_total, ratio)
    )
    print("[info] 预测打包计划：共 %d 卷，每卷文件数=%s"
          % (len(plan), [len(g) for g in plan]))

    if args.selftest:
        print("[selftest] 未写入任何文件，退出。")
        return

    with open(os.path.join(args.out_dir, "corpus_meta.txt"), "w",
              encoding="utf-8") as fp:
        fp.write("generated\tkeyword:high_entropy\n")
        fp.write("target_ratio\t%.6f\n" % args.target_ratio)
        fp.write("raw_total_bytes\t%d\n" % raw_total)
        fp.write("compressed_total_bytes\t%d\n" % comp_total)
        fp.write("measured_ratio\t%.6f\n" % ratio)
        fp.write("volumes\t%d\n" % args.volumes)
        fp.write("files_per_volume\t%d\n" % args.files_per_volume)
        fp.write("file_size_bytes\t%d\n" % (args.file_size_mb * 1024 * 1024))
        fp.write("object_unit_bytes\t%d\n" % (args.object_unit_kib * 1024))
        fp.write("volume_size_bytes\t%d\n" % VOLUME_SIZE)
        fp.write("expected_volume_file_counts\t%s\n"
                 % ",".join(str(len(g)) for g in plan))
    print("[info] 语料已写入：%s" % os.path.abspath(args.out_dir))


if __name__ == "__main__":
    main()
