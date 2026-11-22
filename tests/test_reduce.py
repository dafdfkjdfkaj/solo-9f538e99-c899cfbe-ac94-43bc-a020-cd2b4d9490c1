"""归约: 每批只计一次、按批数限额、跨分片、查询语义."""

import json
import sqlite3

from conftest import make_job, reduce, settlement, submit


def total_sites(*dicts):
    out = {}
    for d in dicts:
        for k, v in d.items():
            out[k] = out.get(k, 0) + v
    return out


def test_reduce_is_capped_by_max_batches_across_shards(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 3, [(1, {"cdn-a": 1}), (2, {"cdn-a": 2}), (3, {"cdn-a": 3})])
    submit(client, day, "b", 1, 3, [(1, {"cdn-b": 4}), (2, {"cdn-b": 5}), (3, {"cdn-b": 6})])

    r = reduce(client, day, 2)
    body = r.json()
    assert body["processed_batches"] == 2
    assert [(s["shard"], s["reduced_batches"]) for s in body["shards"]] == [("a", [1, 2])]
    assert body["day_complete"] is False

    # 继续归约: 上次已计过的不再计, 限额从剩余批数继续
    r = reduce(client, day, 2)
    body = r.json()
    assert body["processed_batches"] == 2
    assert [(s["shard"], s["reduced_batches"]) for s in body["shards"]] == [
        ("a", [3]),
        ("b", [1]),
    ]

    r = reduce(client, day, 10)
    body = r.json()
    assert body["processed_batches"] == 2
    assert body["day_complete"] is True

    q = settlement(client, day, include_complete=True).json()
    assert q["complete"] is True
    assert q["settlement"] == {"cdn-a": 6, "cdn-b": 15}


def test_reduce_specific_shard_while_others_still_running(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 2, [(1, {"cdn": 3}), (2, {"cdn": 4})])
    r = reduce(client, day, 1, shard="a")
    assert r.json()["processed_batches"] == 1
    # b 还没有胜出尝试; 全局归约不会卡住, 也不会误判
    r = reduce(client, day, 5)
    assert r.json()["processed_batches"] == 1
    # 未就绪的分片被显式点名时给出明确错误
    r = reduce(client, day, 5, shard="b")
    assert r.status_code == 409
    assert r.json()["error"] == "shard_not_ready"


def test_batch_body_is_cleared_after_reduce_and_reduce_is_idempotent(client, day, db_path):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 1, [(1, {"cdn": 9})])
    r = reduce(client, day, 5)
    assert r.json()["processed_batches"] == 1
    # 再跑一次不应重复计入
    r = reduce(client, day, 5)
    assert r.json()["processed_batches"] == 0
    conn = sqlite3.connect(db_path)
    rows = conn.execute("SELECT sites_json, reduced_at FROM batches").fetchall()
    assert rows == [(None, rows[0][1])]
    assert rows[0][1] is not None
    conn.close()


def test_settlement_lists_only_pending_until_complete(client, day):
    make_job(client, day, ["a", "b", "c"])
    submit(client, day, "a", 1, 2, [(1, {"cdn": 10}), (2, {"cdn": 20})])
    submit(client, day, "b", 1, 1, [(1, {"edge": 30})])
    q = settlement(client, day).json()
    assert q["complete"] is False
    assert q["settlement"] is None
    assert q["pending_shards"] == ["a", "b", "c"]
    assert [s["state"] for s in q["shards"]] == ["pending", "pending", "no_winner"]

    reduce(client, day, 3)
    q = settlement(client, day).json()
    assert q["complete"] is False
    assert q["pending_shards"] == ["c"]
    assert [s["shard"] for s in q["shards"]] == ["c"]

    submit(client, day, "c", 1, 1, [(1, {"cdn": 5})])
    reduce(client, day, 1)
    q = settlement(client, day).json()
    assert q["complete"] is True
    assert q["pending_shards"] == []
    assert q["shards"] == []
    assert q["settlement"] == {"cdn": 35, "edge": 30}


def test_loser_batches_are_discarded_so_they_never_count(client, day, db_path):
    make_job(client, day, ["a"])
    submit(client, day, "a", 1, 1, [(1, {"cdn": 100})])
    submit(client, day, "a", 2, 1, [(1, {"cdn": 200})])  # 落败
    reduce(client, day, 10)
    q = settlement(client, day, include_complete=True).json()
    assert q["settlement"] == {"cdn": 100}
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0] == 1
    conn.close()


def test_reduce_unknown_shard_and_day_errors(client, day):
    r = reduce(client, "2026-01-01", 1)
    assert r.status_code == 404
    make_job(client, day, ["a"])
    r = reduce(client, day, 1, shard="zzz")
    assert r.status_code == 400
    r = client.get("/settlement", params={"day": "2026-01-01"})
    assert r.status_code == 404
