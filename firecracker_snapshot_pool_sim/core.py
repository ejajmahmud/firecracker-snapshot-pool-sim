"""Discrete-event simulator for warm Firecracker microVM snapshot pools."""
import heapq
import math
import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class PoolConfig:
    max_slots: int = 32
    host_memory_mb: float = 16384.0
    vm_memory_mb: float = 512.0
    cow_base_overhead_mb: float = 64.0
    oversubscription_ratio: float = 1.5
    warm_target: int = 6
    idle_ttl_ms: float = 30000.0
    snapshot_restore_ms: float = 12.0
    cold_boot_ms: float = 140.0
    replenish_ms: float = 45.0
    replenish_concurrency: int = 2
    max_queue_wait_ms: Optional[float] = None

    def __post_init__(self) -> None:
        if self.max_slots <= 0:
            raise ValueError("max_slots must be positive")
        if self.host_memory_mb <= 0 or self.vm_memory_mb <= 0:
            raise ValueError("memory sizes must be positive")
        if self.oversubscription_ratio < 1.0:
            raise ValueError("oversubscription_ratio must be >= 1.0")
        if self.warm_target < 0 or self.warm_target > self.max_slots:
            raise ValueError("warm_target must be between 0 and max_slots")

    @property
    def effective_memory_cap_mb(self) -> float:
        return self.host_memory_mb * self.oversubscription_ratio


@dataclass(frozen=True)
class WorkloadRequest:
    request_id: str
    arrival_ms: float
    hold_ms: float
    dirty_pages_mb: float = 96.0


@dataclass
class _WarmSlot:
    slot_id: int
    created_ms: float
    generation: int


@dataclass
class SimulationReport:
    total_requests: int
    completed_requests: int
    rejected_oom: int
    rejected_timeout: int
    warm_hits: int
    cold_boots: int
    warm_hit_rate: float
    reaped_slots: int
    replenished_slots: int
    wait_p50_ms: float
    wait_p95_ms: float
    wait_p99_ms: float
    wait_max_ms: float
    total_latency_p95_ms: float
    peak_active_vms: int
    peak_committed_memory_mb: float
    memory_oversub_cap_mb: float
    avg_pool_utilization: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "totalRequests": self.total_requests,
            "completedRequests": self.completed_requests,
            "rejectedOom": self.rejected_oom,
            "rejectedTimeout": self.rejected_timeout,
            "warmHits": self.warm_hits,
            "coldBoots": self.cold_boots,
            "warmHitRate": round(self.warm_hit_rate, 4),
            "reapedSlots": self.reaped_slots,
            "replenishedSlots": self.replenished_slots,
            "waitP50Ms": round(self.wait_p50_ms, 3),
            "waitP95Ms": round(self.wait_p95_ms, 3),
            "waitP99Ms": round(self.wait_p99_ms, 3),
            "waitMaxMs": round(self.wait_max_ms, 3),
            "totalLatencyP95Ms": round(self.total_latency_p95_ms, 3),
            "peakActiveVms": self.peak_active_vms,
            "peakCommittedMemoryMb": round(self.peak_committed_memory_mb, 2),
            "memoryOversubCapMb": round(self.memory_oversub_cap_mb, 2),
            "avgPoolUtilization": round(self.avg_pool_utilization, 4),
        }


def _percentile(sorted_vals: Sequence[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = (len(sorted_vals) - 1) * q
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return float(sorted_vals[lo])
    frac = pos - lo
    return float(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac)


class SnapshotPoolSimulator:
    """Event-driven simulator modeling Firecracker snapshot pool dynamics."""

    def __init__(self, config: PoolConfig) -> None:
        self.config = config

    @staticmethod
    def generate_poisson_workload(
        count: int,
        rps: float = 20.0,
        mean_hold_ms: float = 250.0,
        mean_dirty_mb: float = 80.0,
        seed: int = 7,
        burst_factor: float = 1.0,
    ) -> List[WorkloadRequest]:
        """Generate a reproducible Poisson or bursty arrival stream."""
        rng = random.Random(seed)
        t = 0.0
        reqs: List[WorkloadRequest] = []
        rate_per_ms = max(rps, 0.001) / 1000.0
        for idx in range(count):
            effective_rate = rate_per_ms * (burst_factor if (idx % 20) < 5 else 1.0)
            interarrival = rng.expovariate(effective_rate)
            t += interarrival
            hold = max(10.0, rng.expovariate(1.0 / max(mean_hold_ms, 10.0)))
            dirty = max(16.0, min(512.0, rng.gauss(mean_dirty_mb, mean_dirty_mb * 0.25)))
            reqs.append(WorkloadRequest(
                request_id=f"req-{idx:05d}",
                arrival_ms=t,
                hold_ms=hold,
                dirty_pages_mb=dirty,
            ))
        return reqs

    def _active_mem_cost(self, is_warm: bool, dirty_pages_mb: float) -> float:
        if is_warm:
            return min(self.config.vm_memory_mb, self.config.cow_base_overhead_mb + dirty_pages_mb)
        return self.config.vm_memory_mb

    def simulate(self, requests: Sequence[WorkloadRequest]) -> SimulationReport:
        """Run discrete-event simulation over a sequence of WorkloadRequests."""
        ordered = sorted(requests, key=lambda r: r.arrival_ms)
        cfg = self.config
        cap_mb = cfg.effective_memory_cap_mb

        # Event heap: (time_ms, seq, kind, payload)
        # Kinds: 1=REPLENISH_DONE, 2=VM_RELEASE, 3=TTL_REAP, 4=ARRIVAL
        heap: List[Tuple[float, int, int, Any]] = []
        seq = 0

        def push(t_ms: float, kind: int, payload: Any) -> None:
            nonlocal seq
            seq += 1
            heapq.heappush(heap, (t_ms, seq, kind, payload))

        warm_pool: List[_WarmSlot] = []
        next_slot_id = 0
        slot_generation: Dict[int, int] = {}
        active_mem_by_req: Dict[str, float] = {}
        active_count = 0
        committed_mem_mb = 0.0
        replenishing = 0
        pending_arrivals = len(ordered)

        waiting_queue: List[WorkloadRequest] = []

        def has_pending_work() -> bool:
            return pending_arrivals > 0 or active_count > 0 or len(waiting_queue) > 0

        # Pre-seed initial warm_target slots at t=0
        for _ in range(cfg.warm_target):
            if committed_mem_mb + cfg.cow_base_overhead_mb <= cap_mb:
                next_slot_id += 1
                gen = 1
                slot_generation[next_slot_id] = gen
                warm_pool.append(_WarmSlot(slot_id=next_slot_id, created_ms=0.0, generation=gen))
                committed_mem_mb += cfg.cow_base_overhead_mb
                if pending_arrivals > 0:
                    push(cfg.idle_ttl_ms, 3, (next_slot_id, gen))

        for req in ordered:
            push(req.arrival_ms, 4, req)

        wait_times: List[float] = []
        total_latencies: List[float] = []

        warm_hits = 0
        cold_boots = 0
        rejected_oom = 0
        rejected_timeout = 0
        reaped_slots = 0
        replenished_slots = 0
        peak_active = 0
        peak_mem = committed_mem_mb

        last_t = 0.0
        area_active_slots = 0.0

        def schedule_replenish(now_ms: float) -> None:
            nonlocal replenishing
            if not has_pending_work():
                return
            deficit = cfg.warm_target - (len(warm_pool) + replenishing)
            total_occupied = active_count + len(warm_pool) + replenishing
            while deficit > 0 and replenishing < cfg.replenish_concurrency and total_occupied < cfg.max_slots:
                if committed_mem_mb + cfg.cow_base_overhead_mb > cap_mb:
                    break
                replenishing += 1
                deficit -= 1
                total_occupied += 1
                push(now_ms + cfg.replenish_ms, 1, None)

        def try_dispatch(now_ms: float, req: WorkloadRequest) -> str:
            """Return 'dispatched', 'queue', or 'oom'."""
            nonlocal active_count, committed_mem_mb, warm_hits, cold_boots, peak_active, peak_mem
            if active_count >= cfg.max_slots:
                return "queue"

            if warm_pool:
                slot = warm_pool.pop(0)
                # Remove base CoW overhead and add active CoW footprint
                delta = self._active_mem_cost(True, req.dirty_pages_mb) - cfg.cow_base_overhead_mb
                if committed_mem_mb + delta > cap_mb:
                    # Put slot back if even CoW expansion exceeds cap
                    warm_pool.insert(0, slot)
                    return "oom"
                slot_generation[slot.slot_id] = slot_generation.get(slot.slot_id, 0) + 1
                committed_mem_mb += delta
                active_mem_by_req[req.request_id] = self._active_mem_cost(True, req.dirty_pages_mb)
                boot_ms = cfg.snapshot_restore_ms
                warm_hits += 1
            else:
                # Reclaim oldest warm slot if needed? warm_pool is already empty here.
                mem_cost = self._active_mem_cost(False, req.dirty_pages_mb)
                if committed_mem_mb + mem_cost > cap_mb:
                    return "oom"
                committed_mem_mb += mem_cost
                active_mem_by_req[req.request_id] = mem_cost
                boot_ms = cfg.cold_boot_ms
                cold_boots += 1

            active_count += 1
            peak_active = max(peak_active, active_count)
            peak_mem = max(peak_mem, committed_mem_mb)

            wait_ms = now_ms - req.arrival_ms
            total_ms = wait_ms + boot_ms + req.hold_ms
            wait_times.append(wait_ms + boot_ms)
            total_latencies.append(total_ms)
            push(now_ms + boot_ms + req.hold_ms, 2, req.request_id)
            schedule_replenish(now_ms)
            return "dispatched"

        def drain_queue(now_ms: float) -> None:
            nonlocal rejected_timeout, rejected_oom
            while waiting_queue:
                head = waiting_queue[0]
                if cfg.max_queue_wait_ms is not None and (now_ms - head.arrival_ms) > cfg.max_queue_wait_ms:
                    waiting_queue.pop(0)
                    rejected_timeout += 1
                    continue
                status = try_dispatch(now_ms, head)
                if status == "dispatched":
                    waiting_queue.pop(0)
                elif status == "oom":
                    waiting_queue.pop(0)
                    rejected_oom += 1
                else:
                    break

        while heap:
            now_ms, _, kind, payload = heapq.heappop(heap)
            dt = max(0.0, now_ms - last_t)
            area_active_slots += active_count * dt
            last_t = now_ms

            if kind == 1:  # REPLENISH_DONE
                replenishing = max(0, replenishing - 1)
                total_occupied = active_count + len(warm_pool)
                if (
                    has_pending_work()
                    and total_occupied < cfg.max_slots
                    and len(warm_pool) < cfg.warm_target
                    and committed_mem_mb + cfg.cow_base_overhead_mb <= cap_mb
                ):
                    next_slot_id += 1
                    gen = 1
                    slot_generation[next_slot_id] = gen
                    warm_pool.append(_WarmSlot(slot_id=next_slot_id, created_ms=now_ms, generation=gen))
                    committed_mem_mb += cfg.cow_base_overhead_mb
                    peak_mem = max(peak_mem, committed_mem_mb)
                    replenished_slots += 1
                    push(now_ms + cfg.idle_ttl_ms, 3, (next_slot_id, gen))
                    drain_queue(now_ms)
                    schedule_replenish(now_ms)

            elif kind == 2:  # VM_RELEASE
                req_id = payload
                mem = active_mem_by_req.pop(req_id, 0.0)
                committed_mem_mb = max(0.0, committed_mem_mb - mem)
                active_count = max(0, active_count - 1)
                drain_queue(now_ms)
                schedule_replenish(now_ms)

            elif kind == 3:  # TTL_REAP
                slot_id, gen = payload
                if has_pending_work() and slot_generation.get(slot_id) == gen:
                    for idx, s in enumerate(warm_pool):
                        if s.slot_id == slot_id and s.generation == gen:
                            warm_pool.pop(idx)
                            committed_mem_mb = max(0.0, committed_mem_mb - cfg.cow_base_overhead_mb)
                            reaped_slots += 1
                            break
                    schedule_replenish(now_ms)

            elif kind == 4:  # ARRIVAL
                pending_arrivals = max(0, pending_arrivals - 1)
                req: WorkloadRequest = payload
                # If no waiting queue, try immediate dispatch
                if not waiting_queue:
                    status = try_dispatch(now_ms, req)
                    if status == "queue":
                        waiting_queue.append(req)
                    elif status == "oom":
                        rejected_oom += 1
                else:
                    waiting_queue.append(req)

        # Drain any timed-out entries left if max_queue_wait_ms was set
        if waiting_queue:
            rejected_timeout += len(waiting_queue)

        completed = warm_hits + cold_boots
        hit_rate = (warm_hits / completed) if completed > 0 else 0.0
        sorted_waits = sorted(wait_times)
        sorted_totals = sorted(total_latencies)
        avg_util = (area_active_slots / (last_t * cfg.max_slots)) if last_t > 0 else 0.0

        return SimulationReport(
            total_requests=len(ordered),
            completed_requests=completed,
            rejected_oom=rejected_oom,
            rejected_timeout=rejected_timeout,
            warm_hits=warm_hits,
            cold_boots=cold_boots,
            warm_hit_rate=hit_rate,
            reaped_slots=reaped_slots,
            replenished_slots=replenished_slots,
            wait_p50_ms=_percentile(sorted_waits, 0.50),
            wait_p95_ms=_percentile(sorted_waits, 0.95),
            wait_p99_ms=_percentile(sorted_waits, 0.99),
            wait_max_ms=max(sorted_waits) if sorted_waits else 0.0,
            total_latency_p95_ms=_percentile(sorted_totals, 0.95),
            peak_active_vms=peak_active,
            peak_committed_memory_mb=peak_mem,
            memory_oversub_cap_mb=cap_mb,
            avg_pool_utilization=avg_util,
        )


def recommend_warm_target(
    base_config: PoolConfig,
    requests: Sequence[WorkloadRequest],
    target_p95_wait_ms: float = 25.0,
) -> Tuple[int, SimulationReport]:
    """Sweep warm_target from 0..max_slots and return the smallest meeting the p95 SLA."""
    best_report: Optional[SimulationReport] = None
    best_target = base_config.max_slots
    for wt in range(0, base_config.max_slots + 1):
        cfg = PoolConfig(
            max_slots=base_config.max_slots,
            host_memory_mb=base_config.host_memory_mb,
            vm_memory_mb=base_config.vm_memory_mb,
            cow_base_overhead_mb=base_config.cow_base_overhead_mb,
            oversubscription_ratio=base_config.oversubscription_ratio,
            warm_target=wt,
            idle_ttl_ms=base_config.idle_ttl_ms,
            snapshot_restore_ms=base_config.snapshot_restore_ms,
            cold_boot_ms=base_config.cold_boot_ms,
            replenish_ms=base_config.replenish_ms,
            replenish_concurrency=base_config.replenish_concurrency,
            max_queue_wait_ms=base_config.max_queue_wait_ms,
        )
        rep = SnapshotPoolSimulator(cfg).simulate(requests)
        best_report = rep
        best_target = wt
        if rep.rejected_oom == 0 and rep.wait_p95_ms <= target_p95_wait_ms:
            return wt, rep
    assert best_report is not None
    return best_target, best_report
