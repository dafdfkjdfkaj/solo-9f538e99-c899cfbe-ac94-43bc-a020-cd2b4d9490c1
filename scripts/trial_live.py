#!/usr/bin/env python3
"""对着真实运行的 uvicorn 服务试跑:

1. 并发交卷同一分片 -> 恰好一个尝试被采用;
2. 并发调用 /reduce -> 各站点总量精确、每批只计一次;
3. 归约进行到一半时 kill -9 服务进程, 重启后继续归约 -> 总量依然精确;
4. 已全部完成时 /settlement 返回站点总量, 否则只列未完成分片.

用法:
    python scripts/trial_live.py                  # 自起服务 (127.0.0.1:8010)
    python scripts/trial_live.py --base-url URL   # 用已有服务, 不做故障注入
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

DAY = "2026-11-22"
SHARDS = ["s-0", "s-1", "s-2"]
COUNTS = {"s-0": 4, "s-1": 3, "s-2": 2}


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_ready(base_url: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{base_url}/healthz", timeout=1.0).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.15)
    raise SystemExit(f"服务未就绪: {base_url}")


class Server:
    def __init__(self, base_url: str, argv: list[str], env: dict[str, str]):
        self.base_url = base_url
        self.argv = argv
        self.env = env
        self.proc: subprocess.Popen | None = None

    def start(self) -> None:
        self.proc = subprocess.Popen(
            self.argv, env=self.env, start_new_session=True,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        wait_ready(self.base_url)

    def kill9(self) -> None:
        assert self.proc is not None
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(timeout=10)


def post(url, path, body):
    return httpx.post(f"{url}{path}", json=body, timeout=15.0)


def submit(url, shard, attempt_no, batch_count, site_prefix):
    body = {
        "day": DAY,
        "shard": shard,
        "attempt_no": attempt_no,
        "batch_count": batch_count,
        "node": f"node-{attempt_no}",
        "batches": [
            {"batch_no": no, "sites": {site_prefix: no * 7}}
            for no in range(1, batch_count + 1)
        ],
    }
    return post(url, "/attempts", body)


def do_reduce(url, n):
    try:
        return post(url, "/reduce", {"day": DAY, "max_batches": n}).json()
    except httpx.HTTPError as exc:
        return {"processed_batches": 0, "error": repr(exc)}


def settle(url):
    return httpx.get(
        f"{url}/settlement", params={"day": DAY, "include_complete": True}, timeout=15.0
    ).json()


def run(url: str, server: Server | None) -> int:
    print(f"\n== 试跑 {url} ==")
    r = post(url, "/jobs", {"day": DAY, "shards": SHARDS})
    print("开作业:", r.status_code, r.json())

    print("\n[1] 并发交卷: s-0 上 8 个尝试竞争, 同时 s-1/s-2 各交一个")
    def race(attempt_no: int):
        try:
            resp = submit(url, "s-0", attempt_no, COUNTS["s-0"], f"cdn-s0-a{attempt_no}")
            body = resp.json()
            return resp.status_code, body.get("error") or body["attempt"].get("is_winner")
        except Exception as exc:  # noqa: BLE001
            return 0, repr(exc)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(race, range(1, 9)))
    accepted = [r for r in results if r[0] == 200]
    print(f"    200 的请求数 = {len(accepted)} / 8, 详情 = {sorted(results)}")
    if len(accepted) != 1:
        print("!! 并发交卷应恰好采用一个尝试")
        return 1
    for shard in ("s-1", "s-2"):
        submit(url, shard, 1, COUNTS[shard], f"cdn-{shard}")

    st = settle(url)
    win = st["shards"][0]["winner_attempt_no"]
    prefix = {**{s: f"cdn-{s}" for s in SHARDS}, "s-0": f"cdn-s0-a{win}"}
    expected: dict[str, int] = {}
    for shard, count in COUNTS.items():
        for no in range(1, count + 1):
            expected[prefix[shard]] = expected.get(prefix[shard], 0) + no * 7
    print(f"    s-0 采用尝试 = {win}; 期望总量 = {expected}")

    print("\n[2] 并发归约: 6 个客户端, 每轮每客户端 max_batches=1")
    rounds = 0
    while True:
        rounds += 1
        with ThreadPoolExecutor(max_workers=6) as pool:
            outs = list(pool.map(lambda _: do_reduce(url, 1), range(6)))
        processed = sum(o.get("processed_batches", 0) for o in outs)
        st = settle(url)
        print(f"    第 {rounds} 轮处理批数合计 = {processed}, complete={st['complete']}, "
              f"pending={st['pending_shards']}")
        if st["complete"]:
            break
        if processed == 0:
            print("!! 未完成却处理不动")
            return 1
        if rounds == 1 and server is not None:
            print("\n[3] 归约中途 kill -9 服务进程, 等 0.5s 后重启继续")
            server.kill9()
            time.sleep(0.5)
            server.start()
            print("    重启完成, 继续归约")
        if rounds > 12:
            print("!! 归约轮数过多")
            return 1

    st = settle(url)
    print(f"\n[4] 最终: complete={st['complete']} settlement={st['settlement']}")
    if st["settlement"] != expected:
        print(f"!! 总量不符: {st['settlement']} != {expected}")
        return 2

    # 再跑一次归约: 全部已归约, 不应有任何新计入
    again = do_reduce(url, 100)
    print(f"[5] 全部完成后再归约一次: processed_batches={again['processed_batches']} "
          f"(应为 0)")
    if again["processed_batches"] != 0:
        print("!! 重复计入")
        return 3
    print("\nOK: 并发交卷唯一采用, 并发/中断归约总量精确且每批只计一次")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default=None)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--db", default=None)
    args = parser.parse_args()

    if args.base_url:
        wait_ready(args.base_url)
        return run(args.base_url, None)

    port = free_port()
    url = f"http://127.0.0.1:{port}"
    db = args.db or os.path.join(tempfile.mkdtemp(prefix="cdn-trial-"), "settlement.db")
    env = dict(os.environ, CDN_SETTLEMENT_DB=db)
    argv = [args.python, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
            "--port", str(port), "--log-level", "warning"]
    server = Server(url, argv, env)
    print(f"数据库: {db}")
    server.start()
    try:
        return run(url, server)
    finally:
        server.stop()


if __name__ == "__main__":
    sys.exit(main())
