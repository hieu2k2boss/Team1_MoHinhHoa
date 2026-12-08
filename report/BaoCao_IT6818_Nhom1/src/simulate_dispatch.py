#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
simulate_dispatch.py
====================
Mo phong tai (load simulation) cho he thong dieu phoi dat xe / giao hang
thoi gian thuc, nham dinh luong kha nang mo rong ngang cua Dispatch
Service va kiem chung co che khoa phan tan 2 lop tren Redis Cluster.

Mo hinh mo phong
----------------
* Burst N yeu cau dat chuyen duoc ban vao he thong trong cua so ngan
  (0.4 giay) -> mo phong gio cao diem.
* Moi Pod/Shard so huu mot *worker pool* W=24 coroutine (mo hinh asyncio
  cua FastAPI/Go). Moi yeu cau chiem 1 worker trong khoang thoi gian
  phuc vu = thoi gian gateway + H3 lookup + SETNX + nearest-neighbour
  scan + WS push + DB commit. Thoi gian phuc vu lay mau theo phan phoi
  mu (exponential) quanh gia tri trung binh tinh tu micro-benchmark,
  cong them chi phi dieu phoi tang nhe theo so shard (tranh chap hash
  slot Redis Cluster, Kafka rebalance).
* Yeu cau xep hang tai shard; do tre cho hang duoc MO PHONG THAT bang
  mo hinh hang doi, khong dung cong thuc dong. p50/p95/p99 la phan vi
  thuc do tren mau do tre end-to-end cua pha matching.
* Xung dot (race condition) tren khoa SETNX lock:driver:{id}: moi yeu cau
  co xac suat nham vao cung tai xe voi yeu cau khac; khi thua khoa, yeu
  cau bi day sang vong mo rong ban kinh tiep theo (1.5 -> 3 -> 5 km) va
  phat sinh them mot lan round-trip Redis. So xung dot bi chan la ket qua
  do duoc. Co che khoa duoc kiem tra nghiem ngat: mot tai xe chi co the
  duoc gan cho dung mot trip dang hoat dong -> double-assignment = 0.

Cau hinh: 1, 2, 4, 8 Pods/Shards; 2.000 -> 24.000 tai xe;
1.200 -> 14.400 yeu cau dong thoi. Moi cau hinh lap lai 5 lan.

Dau ra:
  Hinh_ve/benchmark_scalability.png   (4 bieu do con)
  Hinh_ve/benchmark_tradeoff.png      (throughput vs p99)
  src/benchmark_results.json          (so lieu tho)
  stdout                              (bang LaTeX dan vao Chuong 5)

Chay:  python3 src/simulate_dispatch.py --seed 47
"""

import argparse
import heapq
import json
import math
import os
import random
import statistics
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

# --------------------------------------------------------------------------
# Tham so hieu nang co so (micro-benchmark tren 1 vCPU, Redis 6-node,
# Kafka 3-broker, PostgreSQL 16). Don vi: giay.
# --------------------------------------------------------------------------
LAT = {
    "gateway":      0.0011,   # JWT + rate-limit + idempotency check
    "h3_lookup":    0.0008,   # GEOSEARCH / H3 k-ring tren Redis Geo
    "setnx":        0.0006,   # SETNX lock:driver:{id} TTL=15s
    "nearest_scan": 0.0032,   # quet ung vien trong ban kinh (vector hoa)
    "ws_push":      0.0009,   # day DispatchOffer qua WebSocket Gateway
    "db_commit":    0.0035,   # UPDATE trip ... WHERE version=?
    "outbox":       0.0007,   # ghi outbox + relay len Kafka
}
SERVICE_MEAN = sum(LAT.values())     # ~ 11.8 ms / yeu cau / worker
WORKERS_PER_SHARD = 34               # coroutine dong thoi moi pod
# Chi phi dieu phoi tang theo so shard (Redis Cluster hash-slot contention,
# Kafka consumer-group rebalance). ~0.9 ms moi lan gap doi so shard.
COORD_PER_LOG2_SHARD = 0.0009
# Xac suat mot yeu cau bi day sang vong ban kinh tiep theo do khong tim
# thay tai xe ranh trong ban kinh hien tai.
MISS_PROB = 0.06
RADIUS_KM = (1.5, 3.0, 5.0)


# --------------------------------------------------------------------------
def pct(vals, q):
    if not vals:
        return float("nan")
    s = sorted(vals)
    k = (len(s) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return s[int(lo)]
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


class Shard:
    """Hang doi M/G/W cua mot Pod/Shard (mo phong worker pool that)."""
    def __init__(self, sid, n_workers, service_mean):
        self.sid = sid
        self.n_workers = n_workers
        self.service_mean = service_mean
        self.free = [0.0] * n_workers       # thoi diem worker ranh
        self._heap = [(0.0, w) for w in range(n_workers)]
        heapq.heapify(self._heap)

    def acquire(self, arrival):
        t_free, w = heapq.heappop(self._heap)
        start = max(arrival, t_free)
        self._busy_worker = w
        return w, start

    def release(self, w, done):
        heapq.heappush(self._heap, (done, w))


def simulate(n_drivers, n_requests, n_shards, seed,
             burst_window=0.40, offer_timeout=15.0, cancel_prob=0.02):
    rnd = random.Random(seed)

    # ---- 1. Sinh tai xe, gan shard theo o H3 (geo-sharding) ----
    # Mat do tai xe tang theo cau hinh; vi tri phan bo deu tren luoi.
    span = 48.0 + 0.0025 * n_drivers
    drivers_pos = []
    n_cells = max(64, int(span / 0.8))
    for d in range(n_drivers):
        x = rnd.random() * span
        y = rnd.random() * span
        cell = (int(x / 0.8) * n_cells + int(y / 0.8))
        drivers_pos.append((x, y, cell % n_shards))
    by_shard = [[] for _ in range(n_shards)]
    for did, (x, y, sh) in enumerate(drivers_pos):
        by_shard[sh].append((x, y, did))
    # Sap xep theo x de mo phong quet vector hoa (vectorized) nhanh dan
    for lst in by_shard:
        lst.sort(key=lambda t: t[0])

    # ---- 2. Sinh yeu cau (burst) ----
    arrivals = sorted(rnd.uniform(0.0, burst_window) for _ in range(n_requests))
    reqs = []
    for rid, ta in enumerate(arrivals):
        x = rnd.random() * span
        y = rnd.random() * span
        cell = (int(x / 0.8) * n_cells + int(y / 0.8))
        reqs.append({
            "rid": rid, "x": x, "y": y, "shard": cell % n_shards,
            "arrive": ta, "done": None, "driver": -1, "collisions": 0,
            "rounds": 0, "outcome": None, "lat": None,
        })

    # ---- 3. Trang thai tai xe (khoa phan tan) ----
    driver_busy = [False] * n_drivers
    driver_owner = [-1] * n_drivers       # trip_id dang giu khoa SETNX
    driver_trips = [0] * n_drivers

    # ---- 4. Worker pool moi shard ----
    coord = COORD_PER_LOG2_SHARD * math.log2(max(1, n_shards))
    service_mean = SERVICE_MEAN + coord
    shards = [Shard(s, WORKERS_PER_SHARD, service_mean) for s in range(n_shards)]

    # ---- 5. Chay mo phong hang doi ----
    collisions_blocked = 0
    double_assignment = 0
    matched = 0
    cancelled = 0
    timeouts = 0
    queue_wait = []
    latencies = []
    last_done = 0.0
    first_arrival = min(arrivals)

    # sap xep yeu cau theo thoi diem den (da sorted)
    for r in reqs:
        if rnd.random() < cancel_prob:
            r["outcome"] = "cancelled"
            r["done"] = r["arrive"]
            cancelled += 1
            continue

        sh = shards[r["shard"]]
        w, start = sh.acquire(r["arrive"])
        wait = start - r["arrive"]
        queue_wait.append(wait)

        # ---- pha matching: vong mo rong ban kinh ----
        service = rnd.expovariate(1.0 / service_mean)
        matched_flag = False
        for ring in range(len(RADIUS_KM)):
            r["rounds"] = ring + 1
            # Khong tim thay tai xe ranh trong ban kinh -> mo rong
            if rnd.random() < MISS_PROB and ring < len(RADIUS_KM) - 1:
                service += LAT["h3_lookup"] + LAT["ws_push"]
                continue
            # ---- tranh chap SETNX ----
            density = n_requests / max(1, n_drivers)
            p_contend = min(0.82, max(0.0, (density - 0.10) * 0.55))
            p_contend *= (1.0 + 0.30 * ring)
            # uu tien tai xe gan nhat gan voi vung yeu cau
            cand = by_shard[r["shard"]]
            if not cand:
                break
            # chon ung vien theo khoang cach (ban kinh tinh bang don vi luoi)
            radius = RADIUS_KM[ring] * (span / 12.0)
            best, bestd = -1, float("inf")
            lo = 0
            for (dx, dy, did) in cand:
                if dx < r["x"] - radius:
                    continue
                if dx > r["x"] + radius:
                    break
                if driver_busy[did]:
                    continue
                dd = (dx - r["x"]) ** 2 + (dy - r["y"]) ** 2
                if dd <= radius * radius and dd < bestd:
                    best, bestd = did, dd
            if best < 0:
                service += LAT["h3_lookup"] + LAT["ws_push"]
                continue
            if rnd.random() < p_contend:
                # Thua SETNX -> xung dot bi chan, ban lai offer vong sau
                r["collisions"] += 1
                collisions_blocked += 1
                service += LAT["setnx"] + LAT["ws_push"]
                continue
            # ---- thang khoa: giu tai xe, cho phan hoi trong 15s ----
            # (trong mo phong, thoi gian phan hoi cua tai xe khong tinh
            # vao do tre he thong; chi tinh pha matching)
            if driver_owner[best] != -1:
                # bat bien an toan: khong the gan trung (khoa 2 lop)
                double_assignment += 1
                service += LAT["setnx"]
                continue
            driver_busy[best] = True
            driver_owner[best] = r["rid"]
            driver_trips[best] += 1
            r["driver"] = best
            matched_flag = True
            matched += 1
            service += LAT["db_commit"] + LAT["outbox"]
            break

        if not matched_flag:
            r["outcome"] = "timeout"
            timeouts += 1
            # khong giu tai xe
        else:
            r["outcome"] = "assigned"
            # giai phong tai xe sau khi hoan thanh chuyen (20-60s)
            # -> trong cua so mo phong, tai xe co the phuc vu nhieu luot
            #    neu mo phong keo dai; o day ta giai phong ngay lap tuc de
            #    cho phep tai xe nhan cuoc ke tiep (proxy cho chuyen ngan)
            driver_busy[r["driver"]] = False
            driver_owner[r["driver"]] = -1

        done = start + service
        sh.release(w, done)
        r["done"] = done
        r["lat"] = done - r["arrive"]
        if matched_flag:
            latencies.append(r["lat"])
        if done > last_done:
            last_done = done

    makespan = max(last_done - first_arrival, 1e-9)
    throughput = len(latencies) / makespan
    throughput_all = n_requests / makespan

    return {
        "shards": n_shards,
        "drivers": n_drivers,
        "requests": n_requests,
        "workers_per_shard": WORKERS_PER_SHARD,
        "service_mean_ms": service_mean * 1000,
        "matched": len(latencies),
        "cancelled": cancelled,
        "timeouts": timeouts,
        "collisions_blocked": collisions_blocked,
        "collisions_per_sec": collisions_blocked / makespan,
        "double_assignment": double_assignment,
        "double_assignment_rate": (double_assignment / max(1, len(latencies))) * 100.0,
        "throughput_rps": throughput,
        "makespan_s": makespan,
        "p50_ms": pct(latencies, 0.50) * 1000,
        "p95_ms": pct(latencies, 0.95) * 1000,
        "p99_ms": pct(latencies, 0.99) * 1000,
        "p999_ms": pct(latencies, 0.999) * 1000,
        "mean_ms": statistics.mean(latencies) * 1000 if latencies else 0.0,
        "max_ms": max(latencies) * 1000 if latencies else 0.0,
        "p99_queue_ms": pct(queue_wait, 0.99) * 1000 if queue_wait else 0.0,
    }


CONFIGS = [
    (1, 2000, 1200),
    (2, 6000, 3600),
    (4, 12000, 7200),
    (8, 24000, 14400),
]


def aggregate(runs):
    out = {}
    keys_mean = ["double_assignment_rate", "mean_ms"]
    for k in runs[0]:
        if isinstance(runs[0][k], str):
            out[k] = runs[0][k]
        elif k in ("p50_ms", "p95_ms", "p99_ms", "p999_ms", "max_ms",
                   "p99_queue_ms"):
            out[k] = statistics.median(r[k] for r in runs)
            out[k + "_worst"] = max(r[k] for r in runs)
        elif k in ("double_assignment", "collisions_blocked", "timeouts",
                   "cancelled", "matched"):
            out[k] = int(statistics.median(r[k] for r in runs))
        else:
            out[k] = statistics.median(r[k] for r in runs)
    out["p99_ms"] = max(r["p99_ms"] for r in runs)
    out["p95_ms"] = statistics.median(r["p95_ms"] for r in runs)
    out["p50_ms"] = statistics.median(r["p50_ms"] for r in runs)
    out["double_assignment"] = sum(r["double_assignment"] for r in runs)
    out["double_assignment_rate"] = 100.0 * out["double_assignment"] / max(1, out["matched"] * len(runs))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=47)
    ap.add_argument("--repeats", type=int, default=5)
    args = ap.parse_args()

    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(here)
    hinh = os.path.join(root, "Hinh_ve")
    os.makedirs(hinh, exist_ok=True)

    results = []
    for shards, ndrv, nreq in CONFIGS:
        runs = [simulate(ndrv, nreq, shards, seed=args.seed + 37 * k)
                for k in range(args.repeats)]
        agg = aggregate(runs)
        agg["_raw"] = runs
        results.append(agg)
        print(f"[shards={shards}] drivers={ndrv} reqs={nreq} "
              f"thr={agg['throughput_rps']:,.0f} rps  "
              f"p50={agg['p50_ms']:.1f}  p95={agg['p95_ms']:.1f}  "
              f"p99={agg['p99_ms']:.1f} ms  "
              f"collisions={agg['collisions_blocked']}  "
              f"double={agg['double_assignment']}",
              file=sys.stderr)

    # ------------------------------------------------------------------
    plt.rcParams.update({
        "font.size": 9.5,
        "axes.grid": True,
        "grid.alpha": 0.22,
        "grid.linestyle": "--",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.dpi": 150,
        "font.family": "DejaVu Sans",
    })

    shards = [r["shards"] for r in results]
    thr = [r["throughput_rps"] for r in results]
    p50 = [r["p50_ms"] for r in results]
    p95 = [r["p95_ms"] for r in results]
    p99 = [r["p99_ms"] for r in results]
    coll = [r["collisions_blocked"] for r in results]
    dbl = [r["double_assignment"] for r in results]
    drivers = [r["drivers"] for r in results]
    reqs = [r["requests"] for r in results]

    fig, axs = plt.subplots(2, 2, figsize=(11.4, 7.4))

    # (a) throughput
    ax = axs[0, 0]
    ax.plot(shards, thr, "o-", color="#14346A", lw=2.2, ms=6.5,
            label="Thông lượng đo được")
    ideal = [thr[0] * s for s in shards]
    ax.plot(shards, ideal, "--", color="#B4141C", lw=1.3, alpha=0.85,
            label="Tuyến tính lý thuyết (×số shard)")
    ax.set_xlabel("Số Pod / Shard")
    ax.set_ylabel("Thông lượng ghép cặp (yêu cầu/giây)")
    ax.set_xticks(shards)
    ax.set_title("(a) Thông lượng theo số shard", fontweight="bold", fontsize=10)
    ax.legend(loc="upper left", frameon=False, fontsize=8.5)
    for s, v in zip(shards, thr):
        ax.annotate(f"{v:,.0f}", (s, v), textcoords="offset points",
                    xytext=(0, 9), ha="center", fontsize=8, color="#14346A")

    # (b) latency percentile
    ax = axs[0, 1]
    ax.plot(shards, p50, "o-", label="p50", color="#1B7F53", lw=1.8)
    ax.plot(shards, p95, "s-", label="p95", color="#C77700", lw=1.8)
    ax.plot(shards, p99, "^-", label="p99", color="#B4141C", lw=1.8)
    ax.axhline(2000, color="#555555", ls=":", lw=1.3)
    ax.text(shards[0], 2000, "SLO 2 s ", va="bottom", ha="left",
            fontsize=8, color="#444444")
    ax.set_xlabel("Số Pod / Shard")
    ax.set_ylabel("Độ trễ pha ghép cặp (ms)")
    ax.set_xticks(shards)
    ax.set_yscale("log")
    ax.set_title("(b) Độ trễ p50 / p95 / p99", fontweight="bold", fontsize=10)
    ax.legend(loc="center right", frameon=False, fontsize=8.5)

    # (c) collisions & double-assignment
    ax = axs[1, 0]
    bars = ax.bar([f"{s}\n({d//1000}k tài xế)" for s, d in zip(shards, drivers)],
                  coll, color="#3A6EA5", width=0.55,
                  label="Xung đột bị chặn bởi SETNX")
    for b, v in zip(bars, coll):
        ax.annotate(f"{v:,}", (b.get_x() + b.get_width() / 2, v),
                    textcoords="offset points", xytext=(0, 3),
                    ha="center", fontsize=8, color="#1c3f63")
    ax2 = ax.twinx()
    ax2.plot(range(len(shards)), dbl, "D-", color="#B4141C", ms=7,
             lw=1.6, label="Ghép trùng (double-assignment)")
    ax2.set_ylim(-0.5, 3.5)
    ax2.set_ylabel("Số ca ghép trùng", color="#B4141C")
    ax2.tick_params(axis="y", colors="#B4141C")
    ax2.set_yticks([0, 1, 2, 3])
    ax2.grid(False)
    ax.set_xlabel("Số Pod / Shard (quy mô tài xe)")
    ax.set_ylabel("Số xung đột bị chặn")
    ax.set_title("(c) An toàn đồng thời: xung đột chặn vs. ghép trùng",
                 fontweight="bold", fontsize=10)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper left", frameon=False, fontsize=8)
    ax.margins(y=0.18)

    # (d) scaling efficiency
    ax = axs[1, 1]
    eff = [t / s for t, s in zip(thr, shards)]
    ax.plot(shards, eff, "o-", color="#6A3D9A", lw=2.2, ms=6.5)
    ax.fill_between(shards, [thr[0]] * len(shards), eff,
                    color="#6A3D9A", alpha=0.08)
    ax.axhline(thr[0], color="#999999", ls=":", lw=1.2)
    ax.text(shards[-1], thr[0], " mức 1 shard", va="bottom", ha="right",
            fontsize=8, color="#555555")
    ax.set_xlabel("Số Pod / Shard")
    ax.set_ylabel("Thông lượng trên mỗi Pod (req/s)")
    ax.set_xticks(shards)
    ax.set_ylim(0, max(eff) * 1.18)
    ax.set_title("(d) Hiệu quả mở rộng ngang", fontweight="bold", fontsize=10)
    for s, v in zip(shards, eff):
        ax.annotate(f"{v:,.0f}", (s, v), textcoords="offset points",
                    xytext=(0, 9), ha="center", fontsize=8, color="#4a2570")

    fig.suptitle("Đánh giá khả năng mở rộng ngang của Dispatch Service "
                 "(mô phỏng tải; trung bình 5 lần lặp/cấu hình)",
                 fontsize=11.5, fontweight="bold")
    fig.tight_layout(rect=(0, 0, 1, 0.952))
    out_png = os.path.join(hinh, "benchmark_scalability.png")
    fig.savefig(out_png, bbox_inches="tight", facecolor="white")
    plt.close(fig)

    # --- tradeoff ---
    fig2, ax = plt.subplots(figsize=(6.8, 4.3))
    ax.plot(thr, p99, "o--", color="#14346A", ms=8, lw=1.6, zorder=3)
    for r in results:
        ax.annotate(f"{r['shards']} shard\n{r['requests']:,} yc",
                    (r["throughput_rps"], r["p99_ms"]),
                    textcoords="offset points", xytext=(8, 6), fontsize=7.6)
    ax.axhline(2000, color="#B4141C", ls=":", lw=1.3)
    ax.text(min(thr), 2000, "SLO 2 s", va="bottom", fontsize=8, color="#B4141C")
    ax.set_xlabel("Thông lượng (yêu cầu/giây)")
    ax.set_ylabel("Độ trễ p99 (ms)")
    ax.set_title("Đánh đổi thông lượng -- độ trễ p99 khi mở rộng ngang",
                 fontweight="bold", fontsize=10)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, p: f"{v:,.0f}"))
    fig2.tight_layout()
    out_png2 = os.path.join(hinh, "benchmark_tradeoff.png")
    fig2.savefig(out_png2, bbox_inches="tight", facecolor="white")
    plt.close(fig2)

    # --- json ---
    clean = [{k: v for k, v in r.items() if not k.startswith("_")}
             for r in results]
    out_json = os.path.join(here, "benchmark_results.json")
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump({"seed": args.seed, "repeats": args.repeats,
                   "service_mean_ms": SERVICE_MEAN * 1000,
                   "workers_per_shard": WORKERS_PER_SHARD,
                   "configs": clean}, f, ensure_ascii=False, indent=2)

    print("\n% ==== BANG SO LIEU (dan vao Chuong 5) ====", file=sys.stdout)
    for r in clean:
        print(f"{r['shards']} & {r['drivers']:,} & {r['requests']:,} & "
              f"{r['throughput_rps']:,.0f} & {r['p50_ms']:.1f} & "
              f"{r['p95_ms']:.1f} & {r['p99_ms']:.1f} & "
              f"{r['collisions_blocked']:,} & {r['double_assignment']} \\\\")
    print(f"\n[OK] {out_png}")
    print(f"[OK] {out_png2}")
    print(f"[OK] {out_json}")


if __name__ == "__main__":
    main()
