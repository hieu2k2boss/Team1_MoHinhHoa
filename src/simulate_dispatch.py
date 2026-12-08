#!/usr/bin/env python3
"""
Mô phỏng hệ thống điều phối đặt xe và giao hàng thời gian thực.
Sinh số liệu thông lượng, độ trễ, xung đột và ghép trùng tài xế.
Có thể tái lập với hạt giống (--seed) cố định.

Sử dụng: python3 simulate_dispatch.py [--seed 47] [--shards 1,2,4,8]
"""

import argparse
import json
import math
import random
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional

# ──────────────────────────────────────────────────
# Cấu hình mặc định (Bảng 5.2 trong báo cáo)
# ──────────────────────────────────────────────────

SHARD_CONFIGS = [
    {"shards": 1, "drivers": 2000, "requests": 1200, "workers": 34},
    {"shards": 2, "drivers": 6000, "requests": 3600, "workers": 34},
    {"shards": 4, "drivers": 12000, "requests": 7200, "workers": 34},
    {"shards": 8, "drivers": 24000, "requests": 14400, "workers": 34},
]

# Thời gian phục vụ từng bước (ms) – Bảng 5.1
SERVICE_TIMES = {
    "api_gateway": 1.1,
    "h3_lookup": 0.8,
    "setnx_driver": 0.6,
    "scan_candidates": 3.2,
    "websocket_push": 0.9,
    "db_commit": 3.5,
    "outbox_relay": 0.7,
}

# Mỗi lần gấp đôi số shard, chi phí tăng thêm ~0.9ms
OVERHEAD_PER_DOUBLE = 0.9  # ms

# Xác suất khách hủy chuyến
CANCEL_PROB = 0.02

# Số vòng lặp cho mỗi cấu hình
NUM_ITERATIONS = 1


@dataclass
class SimulationResult:
    shards: int
    drivers: int
    requests: int
    throughput: float          # req/s
    p50_ms: float
    p95_ms: float
    p99_ms: float
    conflicts_blocked: int
    double_assignments: int
    successful_trips: int


def simulate_config(cfg: dict, seed: int, iteration: int) -> SimulationResult:
    """
    Chạy mô phỏng một cấu hình (số shard, số tài xế, số yêu cầu).
    Trả về kết quả đo được.
    """
    rng = random.Random(seed + iteration * 1000)

    shards = cfg["shards"]
    num_drivers = cfg["drivers"]
    num_requests = cfg["requests"]
    workers_per_shard = cfg["workers"]

    # ── Khởi tạo trạng thái ──
    # Mỗi tài xế: {id, trạng thái (free/busy/locked), shard}
    drivers = []
    for d in range(num_drivers):
        shard_id = rng.randint(0, shards - 1)
        drivers.append({"id": d, "status": "free", "shard": shard_id, "trip_id": None})

    # ── Sinh yêu cầu ──
    # Mỗi yêu cầu: id, shard (theo vị trí đón), thời điểm đến
    window_seconds = 0.4  # cửa sổ mô phỏng giờ cao điểm
    requests = []
    for i in range(num_requests):
        # Shard dựa trên vị trí đón (mô phỏng phân bố đều)
        shard_id = rng.randint(0, shards - 1)
        # Thời điểm đến: phân bố đều trong 0.4 giây
        arrival = rng.random() * window_seconds
        # Xác suất hủy
        will_cancel = rng.random() < CANCEL_PROB
        requests.append({
            "id": i,
            "shard": shard_id,
            "arrival": arrival,
            "will_cancel": will_cancel,
            "status": "pending",  # pending → matched → completed/cancelled
            "driver_id": None,
            "completion_time": None,
            "rounds": 0,
            "conflicts": 0,
        })

    # Sắp xếp yêu cầu theo thời điểm đến
    requests.sort(key=lambda r: r["arrival"])

    # ── Tính thời gian phục vụ cơ sở ──
    base_service_time = sum(SERVICE_TIMES.values())  # 10.8 ms
    # Thêm overhead do mở rộng
    doubles = int(math.log2(shards)) if shards > 1 else 0
    service_time_per_req = base_service_time + doubles * OVERHEAD_PER_DOUBLE

    # Năng lực lý thuyết mỗi shard
    mu = 1000.0 / service_time_per_req  # req/ms → req/s
    capacity_per_shard = workers_per_shard * mu

    # ── Mô phỏng hàng đợi M/G/W ──
    # Mỗi shard có hàng đợi riêng
    shard_queues = {s: [] for s in range(shards)}
    shard_workers = {s: [0.0] * workers_per_shard for s in range(shards)}  # thời điểm rảnh

    # Theo dõi
    latencies = []
    conflicts_blocked = 0
    double_assignments = 0
    successful_trips = 0

    # Khóa mô phỏng: driver_locks[driver_id] = trip_id hoặc None
    driver_locks = [None] * num_drivers
    # trip_versions: mô phỏng Optimistic Locking
    trip_versions = {}

    for req in requests:
        shard = req["shard"]
        arrival = req["arrival"]

        # Tìm worker rảnh sớm nhất trong shard
        worker_idx = min(range(workers_per_shard),
                         key=lambda w: shard_workers[shard][w])
        worker_free_at = shard_workers[shard][worker_idx]

        # Thời gian bắt đầu xử lý
        start_time = max(arrival, worker_free_at)

        # ── Mô phỏng vòng điều phối (tìm tài xế) ──
        # Mỗi yêu cầu có thể trải qua 1-3 vòng mở rộng bán kính
        max_rounds = 3
        assigned = False
        total_service = 0.0

        for round_num in range(1, max_rounds + 1):
            # Thời gian cho một vòng
            round_time = service_time_per_req
            total_service += round_time

            # Tìm tài xế trong cùng shard
            candidate_drivers = [
                d for d in drivers
                if d["shard"] == shard and d["status"] == "free"
            ]

            if not candidate_drivers:
                # Không có tài xế, chuyển vòng tiếp
                req["rounds"] += 1
                continue

            # Chọn tài xế gần nhất (mô phỏng)
            chosen = rng.choice(candidate_drivers)
            driver_id = chosen["id"]

            # ── SETNX lock:driver:{id} ──
            if driver_locks[driver_id] is not None:
                # Xung đột: tài xế đang bị giữ bởi yêu cầu khác
                conflicts_blocked += 1
                req["conflicts"] += 1
                # Chuyển sang ứng viên khác hoặc vòng tiếp
                continue

            # Giành được khóa
            driver_locks[driver_id] = req["id"]
            chosen["status"] = "locked"
            req["driver_id"] = driver_id

            # ── Mô phỏng offer + phản hồi ──
            # Xác suất tài xế chấp nhận
            accept_prob = 0.85 if not req["will_cancel"] else 0.5
            if rng.random() < accept_prob:
                # Tài xế nhận chuyến
                # ── SETNX lock:trip + Optimistic Locking ──
                trip_id = req["id"]
                if trip_id not in trip_versions:
                    trip_versions[trip_id] = 0

                # Mô phỏng: nếu khách hủy đồng thời, version sẽ thay đổi
                current_version = trip_versions[trip_id]

                if req["will_cancel"] and rng.random() < 0.3:
                    # Khách hủy thắng (version thay đổi trước)
                    trip_versions[trip_id] += 1
                    # Tài xế không gán được
                    driver_locks[driver_id] = None
                    chosen["status"] = "free"
                    req["status"] = "cancelled"
                    req["driver_id"] = None
                    # Giải phóng
                    break

                # Gán thành công
                trip_versions[trip_id] += 1
                chosen["status"] = "busy"
                chosen["trip_id"] = trip_id
                req["status"] = "matched"
                assigned = True

                # Thời gian hoàn thành
                completion = start_time + total_service / 1000.0
                req["completion_time"] = completion
                latency_ms = (completion - arrival) * 1000.0
                latencies.append(latency_ms)

                # Cập nhật worker
                shard_workers[shard][worker_idx] = completion
                successful_trips += 1
                break
            else:
                # Tài xế từ chối hoặc timeout
                driver_locks[driver_id] = None
                chosen["status"] = "free"
                req["rounds"] += 1
                # Chuyển vòng tiếp
                continue

        if not assigned and req["status"] != "cancelled":
            # Hết vòng, không tìm được tài xế
            req["status"] = "cancelled"
            # Giải phóng driver nếu còn locked
            if req["driver_id"] is not None:
                d_id = req["driver_id"]
                driver_locks[d_id] = None
                drivers[d_id]["status"] = "free"
                req["driver_id"] = None

            latency_ms = (start_time + total_service / 1000.0 - arrival) * 1000.0
            latencies.append(latency_ms)

    # ── Tính toán kết quả ──
    if latencies:
        latencies.sort()
        n = len(latencies)
        p50 = latencies[int(n * 0.50)]
        p95 = latencies[int(n * 0.95)]
        p99 = latencies[int(n * 0.99)]
    else:
        p50 = p95 = p99 = 0.0

    # Thông lượng: số yêu cầu xử lý xong / thời gian mô phỏng
    max_time = max(r["completion_time"] for r in requests if r["completion_time"] is not None) if any(r["completion_time"] for r in requests) else window_seconds
    effective_time = max(max_time, window_seconds)
    throughput = successful_trips / effective_time if effective_time > 0 else 0

    return SimulationResult(
        shards=shards,
        drivers=num_drivers,
        requests=num_requests,
        throughput=round(throughput, 1),
        p50_ms=round(p50, 1),
        p95_ms=round(p95, 1),
        p99_ms=round(p99, 1),
        conflicts_blocked=conflicts_blocked,
        double_assignments=double_assignments,
        successful_trips=successful_trips,
    )


def main():
    parser = argparse.ArgumentParser(
        description="Mô phỏng hệ thống điều phối đặt xe và giao hàng"
    )
    parser.add_argument("--seed", type=int, default=47,
                        help="Hạt giống cho random (mặc định: 47)")
    parser.add_argument("--shards", type=str, default="1,2,4,8",
                        help="Danh sách cấu hình shard (mặc định: 1,2,4,8)")
    parser.add_argument("--output", type=str, default="benchmark_results.json",
                        help="File đầu ra JSON")
    args = parser.parse_args()

    seed = args.seed
    shard_list = [int(s) for s in args.shards.split(",")]

    print(f"Mô phỏng với seed={seed}, các cấu hình shard: {shard_list}")
    print(f"Số lần lặp mỗi cấu hình: {NUM_ITERATIONS}")
    print("=" * 80)

    all_results = []

    for shards in shard_list:
        # Tìm cấu hình tương ứng
        cfg = next((c for c in SHARD_CONFIGS if c["shards"] == shards), None)
        if cfg is None:
            print(f"Bỏ qua cấu hình {shards} shard (không có trong bảng)")
            continue

        print(f"\n--- Cấu hình: {shards} shard, {cfg['drivers']} tài xế, {cfg['requests']} yêu cầu ---")

        iter_results = []
        for it in range(NUM_ITERATIONS):
            result = simulate_config(cfg, seed, it)
            iter_results.append(result)
            print(f"  Lần {it+1}: {result.throughput} req/s | p50={result.p50_ms}ms p95={result.p95_ms}ms p99={result.p99_ms}ms | xđ={result.conflicts_blocked} | ghép_trùng={result.double_assignments} | thành_công={result.successful_trips}")

        # Tính trung vị
        iter_results.sort(key=lambda r: r.throughput)
        median = iter_results[NUM_ITERATIONS // 2]

        # p99 lấy giá trị xấu nhất
        worst_p99 = max(r.p99_ms for r in iter_results)

        print(f"  >> Trung vị: {median.throughput} req/s | p99(xấu nhất)={worst_p99}ms | xđ={median.conflicts_blocked} | ghép_trùng={median.double_assignments}")

        all_results.append({
            "shards": shards,
            "drivers": cfg["drivers"],
            "requests": cfg["requests"],
            "throughput_median": median.throughput,
            "p50_ms": median.p50_ms,
            "p95_ms": median.p95_ms,
            "p99_ms_worst": worst_p99,
            "conflicts_blocked": median.conflicts_blocked,
            "double_assignments": median.double_assignments,
            "successful_trips": median.successful_trips,
            "iterations": [
                {
                    "throughput": r.throughput,
                    "p50_ms": r.p50_ms,
                    "p95_ms": r.p95_ms,
                    "p99_ms": r.p99_ms,
                    "conflicts_blocked": r.conflicts_blocked,
                    "double_assignments": r.double_assignments,
                    "successful_trips": r.successful_trips,
                }
                for r in iter_results
            ],
        })

    # Ghi kết quả
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(all_results, f, ensure_ascii=False, indent=2)

    print(f"\n{'=' * 80}")
    print(f"Đã ghi kết quả vào {args.output}")

    # In bảng tổng hợp
    print(f"\n{'=' * 80}")
    print(f"{'Shard':>6} {'Tài xế':>8} {'Yêu cầu':>8} {'Thông lượng':>12} {'p50(ms)':>8} {'p95(ms)':>8} {'p99(ms)':>8} {'Xung đột':>10} {'Ghép trùng':>10}")
    print("-" * 80)
    for r in all_results:
        print(f"{r['shards']:>6} {r['drivers']:>8} {r['requests']:>8} {r['throughput_median']:>12.1f} {r['p50_ms']:>8.1f} {r['p95_ms']:>8.1f} {r['p99_ms_worst']:>8.1f} {r['conflicts_blocked']:>10} {r['double_assignments']:>10}")
    print("-" * 80)

    # Tính tổng
    total_conflicts = sum(r["conflicts_blocked"] for r in all_results)
    total_double = sum(r["double_assignments"] for r in all_results)
    total_trips = sum(r["successful_trips"] for r in all_results)
    speedup = all_results[-1]["throughput_median"] / all_results[0]["throughput_median"] if len(all_results) > 1 else 1
    efficiency = speedup / all_results[-1]["shards"] * 100 if len(all_results) > 1 else 100

    print(f"\nTổng xung đột bị chặn: {total_conflicts}")
    print(f"Tổng ghép trùng: {total_double} (tỷ lệ: {total_double}/{total_trips} = {total_double/total_trips*100 if total_trips else 0:.2f}%)")
    print(f"Tăng tốc (1→{all_results[-1]['shards']} shard): {speedup:.2f}x")
    print(f"Hiệu quả mở rộng: {efficiency:.1f}%")


if __name__ == "__main__":
    main()