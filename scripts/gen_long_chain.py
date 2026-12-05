#!/usr/bin/env python3
"""生成 N 个 rank 串成的无环等待链（默认 N=1000），用于压测卡点报告。

结构：
* 组 G_i = (r_i, r_{i+1})，i = 0..N-2；r_i 发起 G_i 后等待，缺席者是 r_{i+1}。
* 末位 r_{N-1} 计划为空：上线即“执行完计划”，成为链尾锚点，记进 absent_finished。
* 等待边 r_i -> r_{i+1}（i=0..N-2）组成无环链：没有强连通分量，cycles 必须为空；
  但 blocked / wait_for_edges 要把全部 N-1 个卡点报全。

用法：
  python3 -I scripts/gen_long_chain.py --ranks 1000            # 打印 JSON 请求体
  python3 -I scripts/gen_long_chain.py --ranks 1000 --out-dir DIR  # 写 groups.txt/rank_*.txt
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def build_payload(n: int) -> dict:
    groups = {f"G{i}": [f"r{i}", f"r{i + 1}"] for i in range(n - 1)}
    plans: dict = {}
    for i in range(n - 1):
        plans[f"r{i}"] = [
            {"type": "IBARRIER", "group": f"G{i}", "handle": "h0"},
            {"type": "WAIT", "handle": "h0"},
        ]
    plans[f"r{n - 1}"] = []  # 链尾：空计划，已结束且缺席 G_{N-2} 第 1 轮
    return {"groups": groups, "plans": plans}


def write_dir(payload: dict, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    lines = [f"# 由 scripts/gen_long_chain.py 生成：无环等待链"]
    for gid, members in payload["groups"].items():
        lines.append(f"{gid}: {', '.join(members)}")
    (out_dir / "groups.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    for rank, ops in payload["plans"].items():
        text = ""
        if ops:
            text = f"IBARRIER {ops[0]['group']} h0\nWAIT h0\n"
        else:
            text = "# 链尾 rank：空计划，执行完即结束\n"
        (out_dir / f"rank_{rank}.txt").write_text(text, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="生成无环等待链压测数据")
    parser.add_argument("--ranks", type=int, default=1000,
                        help="rank 总数（含链尾空计划 rank），默认 1000")
    parser.add_argument("--out-dir", type=Path, default=None,
                        help="若指定则写成 groups.txt/rank_*.txt 目录，否则打印 JSON")
    args = parser.parse_args(argv)
    if args.ranks < 2:
        parser.error("--ranks 至少为 2")

    payload = build_payload(args.ranks)
    if args.out_dir:
        write_dir(payload, args.out_dir)
        print(f"已写入 {args.ranks} 个 rank 的无环等待链到 {args.out_dir}")
    else:
        json.dump(payload, sys.stdout, ensure_ascii=False)
        sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
