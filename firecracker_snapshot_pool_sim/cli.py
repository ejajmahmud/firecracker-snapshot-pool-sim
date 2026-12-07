"""CLI for Firecracker Snapshot Pool Sim."""
import argparse
import json
from typing import List, Optional
from .core import PoolConfig, SnapshotPoolSimulator, recommend_warm_target


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Simulate a warm Firecracker microVM snapshot pool")
    parser.add_argument("--requests", type=int, default=150, help="Number of synthetic requests")
    parser.add_argument("--rps", type=float, default=20.0, help="Request arrival rate per second")
    parser.add_argument("--max-slots", type=int, default=24, help="Maximum concurrent microVM slots")
    parser.add_argument("--warm-target", type=int, default=6, help="Target warm snapshot slots")
    parser.add_argument("--host-mem-mb", type=float, default=16384.0, help="Host physical RAM in MB")
    parser.add_argument("--oversub", type=float, default=1.5, help="Memory oversubscription ratio")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for arrival stream")
    parser.add_argument("--recommend-sla-ms", type=float, default=None, help="Find smallest warm_target meeting p95 SLA")
    args = parser.parse_args(argv)

    cfg = PoolConfig(
        max_slots=args.max_slots,
        host_memory_mb=args.host_mem_mb,
        oversubscription_ratio=args.oversub,
        warm_target=min(args.warm_target, args.max_slots),
    )
    reqs = SnapshotPoolSimulator.generate_poisson_workload(count=args.requests, rps=args.rps, seed=args.seed)
    if args.recommend_sla_ms is not None:
        wt, report = recommend_warm_target(cfg, reqs, target_p95_wait_ms=args.recommend_sla_ms)
        out = {"recommendedWarmTarget": wt, "report": report.to_dict()}
    else:
        report = SnapshotPoolSimulator(cfg).simulate(reqs)
        out = report.to_dict()
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
