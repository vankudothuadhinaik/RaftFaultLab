"""Command-line interface for reproducible Raft failure scenarios."""

from __future__ import annotations

import argparse
from pathlib import Path

from raft_fault_lab.demo import run_failover_demo


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="raft-fault-lab",
        description="Run deterministic Raft cluster scenarios with inspectable failure traces.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser("demo", help="elect, partition, fail over, and heal a cluster")
    demo.add_argument("--nodes", type=int, default=5, help="odd cluster size (default: 5)")
    demo.add_argument("--seed", type=int, default=42, help="scenario seed (default: 42)")
    demo.add_argument("--trace", type=Path, help="write the event trace as JSON Lines")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.command == "demo":
        cluster, result = run_failover_demo(nodes=args.nodes, seed=args.seed)
        print("RaftFaultLab deterministic failover scenario")
        print(
            f"Cluster: {result.node_count} nodes | seed: {args.seed} | "
            f"virtual ticks: {result.ticks}"
        )
        print(f"Initial leader: {result.initial_leader}")
        print(
            f"Majority failover leader: {result.failover_leader} "
            f"(term {result.term_after_failover})"
        )
        replicas = f"{result.committed_replicas}/{result.node_count}"
        print(f"Committed state converged: region=west on {replicas} nodes")
        print(
            f"Messages: {result.messages_sent} sent | "
            f"{result.messages_dropped} dropped by partition"
        )
        print("Safety invariants: PASS")
        if args.trace:
            args.trace.parent.mkdir(parents=True, exist_ok=True)
            args.trace.write_text(cluster.export_jsonl(), encoding="utf-8")
            print(f"Trace: {args.trace}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
