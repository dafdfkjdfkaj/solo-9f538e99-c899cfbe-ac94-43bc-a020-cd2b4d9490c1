"""并发交卷 / 并发归约 / 归约中断 (进程内故障注入) 的不变量测试."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.db import BatchInput, Store, Superseded


@pytest.fixture()
def store(db_path):
    s = Store(db_path)
    s.init()
    return s


def _submit_payload(day, shard, attempt_no, count, site_prefix):
    return dict(
        day=day,
        shard=shard,
        attempt_no=attempt_no,
        node=f"node-{attempt_no}",
        batch_count=count,
        batches=[BatchInput(no, {site_prefix: no}) for no in range(1, count + 1)],
    )


def test_concurrent_submissions_of_same_shard_have_one_winner(store, day_obj):
    """多个线程并发交卷同一分片: 恰好一个尝试胜出, 其余一律 superseded."""
    store.create_job(day_obj, ["s1", "s2"])

    def work(attempt_no):
        try:
            out = store.submit_attempt(
                **_submit_payload(day_obj, "s1", attempt_no, 3, f"cdn-{attempt_no}")
            )
            return ("ok", out.attempt_no)
        except Superseded:
            return ("superseded", attempt_no)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(work, range(1, 9)))

    winners = [r for r in results if r[0] == "ok"]
    assert len(winners) == 1, results
    # 只有胜出尝试的批次正文保留
    rows = store.settlement(day_obj).shards
    assert rows[0].winner_attempt_no == winners[0][1]
    assert rows[0].batches_declared == 3


def test_concurrent_reduce_never_double_counts(store, day, day_obj):
    """多个线程并发归约同一批: 每批只计一次, 总量精确等于一次归约的结果."""
    store.create_job(day_obj, ["s1", "s2"])
    totals = {}
    for shard, prefix in (("s1", "cdn-a"), ("s2", "cdn-b")):
        batches = [(no, {prefix: no}) for no in range(1, 6)]
        store.submit_attempt(
            day=day_obj,
            shard=shard,
            attempt_no=1,
            node="n",
            batch_count=5,
            batches=[BatchInput(no, sites) for no, sites in batches],
        )
        for no, sites in batches:
            for k, v in sites.items():
                totals[k] = totals.get(k, 0) + v

    errors: list[BaseException] = []

    def worker():
        try:
            store.reduce(day=day_obj, shard=None, max_batches=10)
        except BaseException as exc:  # pragma: no cover - 失败时由断言暴露
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, errors
    status = store.settlement(day_obj)
    assert status.complete is True
    assert status.settlement == totals


def test_reduce_interrupted_midway_can_resume_without_double_count(store, day_obj, monkeypatch):
    """模拟归约进程在第 N 批后被杀: 已提交的批次生效, 未提交的保持未归约."""
    store.create_job(day_obj, ["s1"])
    sites = {f"cdn-{i}": i for i in range(1, 22)}
    store.submit_attempt(
        day=day_obj,
        shard="s1",
        attempt_no=1,
        node="n",
        batch_count=20,
        batches=[BatchInput(no, {f"cdn-{no % 5}": no}) for no in range(1, 21)],
    )

    real = Store._reduce_one_batch
    state = {"calls": 0}

    def flaky(self, *args, **kwargs):
        state["calls"] += 1
        if state["calls"] > 5:
            raise RuntimeError("模拟进程在归约中途退出")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Store, "_reduce_one_batch", flaky)
    with pytest.raises(RuntimeError, match="中途退出"):
        store.reduce(day=day_obj, shard=None, max_batches=20)
    monkeypatch.setattr(Store, "_reduce_one_batch", real)

    # 已完成 5 批, 其余 15 批完好可继续
    mid = store.settlement(day_obj)
    assert mid.complete is False
    assert mid.shards[0].batches_reduced == 5

    out = store.reduce(day=day_obj, shard=None, max_batches=20)
    assert out.processed_batches == 15

    final = store.settlement(day_obj)
    assert final.complete is True
    expected = {f"cdn-{no % 5}": 0 for no in range(1, 21)}
    for no in range(1, 21):
        expected[f"cdn-{no % 5}"] += no
    assert final.settlement == expected


def test_retried_reduce_after_crash_does_not_double_count(store, day_obj):
    """同一 reduce 请求重放 (超时重试) 不改变结算总量."""
    store.create_job(day_obj, ["s1"])
    store.submit_attempt(
        day=day_obj,
        shard="s1",
        attempt_no=1,
        node="n",
        batch_count=3,
        batches=[BatchInput(no, {"cdn": 10}) for no in (1, 2, 3)],
    )
    store.reduce(day=day_obj, shard=None, max_batches=1)
    store.reduce(day=day_obj, shard=None, max_batches=1)
    store.reduce(day=day_obj, shard=None, max_batches=1)
    for _ in range(3):
        store.reduce(day=day_obj, shard=None, max_batches=3)
    assert store.settlement(day_obj).settlement == {"cdn": 30}


def test_restart_reuses_persisted_state(store, day_obj, db_path):
    """新进程/新 Store 实例接着上一个实例的进度继续归约."""
    store.create_job(day_obj, ["s1", "s2"])
    for shard in ("s1", "s2"):
        store.submit_attempt(
            day=day_obj,
            shard=shard,
            attempt_no=1,
            node="n",
            batch_count=4,
            batches=[BatchInput(no, {"cdn": 5}) for no in range(1, 5)],
        )
    store.reduce(day=day_obj, shard=None, max_batches=3)
    fresh = Store(db_path)
    fresh.init()
    assert fresh.settlement(day_obj).shards[0].batches_reduced == 3
    out = fresh.reduce(day=day_obj, shard=None, max_batches=5)
    assert out.processed_batches == 5
    assert fresh.settlement(day_obj).settlement == {"cdn": 40}


def test_interleaved_submit_and_reduce_keep_totals_exact(store, day_obj):
    """交卷与归约交错进行: 可在其它分片仍在交卷时归约, 最终总量仍精确."""
    shards = [f"s{i}" for i in range(6)]
    store.create_job(day_obj, shards)
    expected: dict[str, int] = {}
    done = threading.Event()
    errors: list[BaseException] = []

    def submitter(shard: str) -> None:
        try:
            batches = [(no, {f"cdn-{shard}": no}) for no in range(1, 11)]
            store.submit_attempt(
                day=day_obj,
                shard=shard,
                attempt_no=1,
                node="n",
                batch_count=10,
                batches=[BatchInput(no, sites) for no, sites in batches],
            )
            for no, sites in batches:
                for k, v in sites.items():
                    with lock:
                        expected[k] = expected.get(k, 0) + v
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def reducer() -> None:
        try:
            while not done.is_set():
                store.reduce(day=day_obj, shard=None, max_batches=7)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    lock = threading.Lock()
    subs = [threading.Thread(target=submitter, args=(s,)) for s in shards]
    reds = [threading.Thread(target=reducer) for _ in range(2)]
    for t in reds:
        t.start()
    for t in subs:
        t.start()
    for t in subs:
        t.join()
    done.set()
    for t in reds:
        t.join()

    assert not errors, errors
    store.reduce(day=day_obj, shard=None, max_batches=1000)
    status = store.settlement(day_obj)
    assert status.complete is True
    assert status.settlement == expected
