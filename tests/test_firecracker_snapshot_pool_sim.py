import contextlib
import io
import json
import unittest
from firecracker_snapshot_pool_sim import (
    PoolConfig,
    SnapshotPoolSimulator,
    WorkloadRequest,
    recommend_warm_target,
)
from firecracker_snapshot_pool_sim.cli import main


class TestFirecrackerSnapshotPoolSim(unittest.TestCase):
    def test_warm_pool_achieves_fast_cow_restore(self):
        cfg = PoolConfig(max_slots=8, warm_target=4, snapshot_restore_ms=10.0, cold_boot_ms=150.0)
        reqs = [
            WorkloadRequest(request_id=f"r-{i}", arrival_ms=i * 50.0, hold_ms=30.0)
            for i in range(4)
        ]
        rep = SnapshotPoolSimulator(cfg).simulate(reqs)
        self.assertEqual(rep.completed_requests, 4)
        self.assertEqual(rep.warm_hits, 4)
        self.assertEqual(rep.cold_boots, 0)
        self.assertLess(rep.wait_p95_ms, 20.0)

    def test_zero_warm_target_forces_cold_boots(self):
        cfg = PoolConfig(max_slots=8, warm_target=0, snapshot_restore_ms=10.0, cold_boot_ms=140.0)
        reqs = [WorkloadRequest(request_id=f"r-{i}", arrival_ms=i * 10.0, hold_ms=40.0) for i in range(5)]
        rep = SnapshotPoolSimulator(cfg).simulate(reqs)
        self.assertEqual(rep.cold_boots, 5)
        self.assertEqual(rep.warm_hits, 0)
        self.assertGreaterEqual(rep.wait_p95_ms, 140.0)

    def test_memory_oversubscription_rejects_oom(self):
        cfg = PoolConfig(
            max_slots=10,
            host_memory_mb=1024.0,
            vm_memory_mb=512.0,
            oversubscription_ratio=1.0,
            warm_target=0,
        )
        reqs = [WorkloadRequest(request_id=f"r-{i}", arrival_ms=0.0, hold_ms=500.0) for i in range(5)]
        rep = SnapshotPoolSimulator(cfg).simulate(reqs)
        self.assertEqual(rep.completed_requests, 2)
        self.assertEqual(rep.rejected_oom, 3)

    def test_idle_ttl_reaps_unused_warm_slots(self):
        cfg = PoolConfig(max_slots=8, warm_target=3, idle_ttl_ms=100.0, replenish_ms=20.0)
        reqs = [WorkloadRequest(request_id="late", arrival_ms=250.0, hold_ms=20.0)]
        rep = SnapshotPoolSimulator(cfg).simulate(reqs)
        self.assertGreaterEqual(rep.reaped_slots, 3)
        self.assertGreaterEqual(rep.replenished_slots, 3)

    def test_recommend_warm_target_finds_sla_knee(self):
        cfg = PoolConfig(max_slots=12, host_memory_mb=16384.0, warm_target=0, replenish_ms=20.0)
        reqs = SnapshotPoolSimulator.generate_poisson_workload(count=60, rps=15.0, mean_hold_ms=120.0, seed=11)
        wt, rep = recommend_warm_target(cfg, reqs, target_p95_wait_ms=30.0)
        self.assertGreaterEqual(wt, 1)
        self.assertLessEqual(rep.wait_p95_ms, 30.0)

    def test_cli_outputs_valid_json_metrics(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main(["--requests", "40", "--warm-target", "5", "--seed", "9"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["totalRequests"], 40)
        self.assertIn("warmHitRate", data)


if __name__ == "__main__":
    unittest.main()
