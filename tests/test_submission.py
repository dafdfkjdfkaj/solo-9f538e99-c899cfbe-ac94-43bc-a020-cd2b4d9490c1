"""作业开立、交卷回执、冲突与胜出判定."""

from conftest import make_job, reduce, submit


def test_job_create_is_idempotent_and_manifest_is_stable(client, day):
    r = make_job(client, day, ["a", "b"])
    assert r.status_code == 201
    assert r.json()["created"] is True
    r2 = make_job(client, day, ["a", "b"])
    assert r2.status_code == 200
    assert r2.json()["created"] is False
    # 顺序不同但分片集合相同: 幂等, 沿用首次落库的顺序
    r2b = make_job(client, day, ["b", "a"])
    assert r2b.status_code == 200
    assert r2b.json()["shards"] == ["a", "b"]
    # 分片集合变了: 冲突
    r3 = make_job(client, day, ["a", "b", "c"])
    assert r3.status_code == 409
    assert r3.json()["error"] == "manifest_conflict"


def test_job_requires_manifest_and_unknown_shard_rejected(client, day):
    r = client.post("/jobs", json={"day": day, "shards": []})
    assert r.status_code == 422
    make_job(client, day, ["a", "b"])
    r = submit(client, day, "nope", 1, 1, [(1, {"x": 1})])
    assert r.status_code == 400
    assert r.json()["error"] == "unknown_shard"


def test_duplicate_batch_numbers_in_one_request_rejected(client, day):
    make_job(client, day, ["a", "b"])
    r = submit(client, day, "a", 1, 2, [(1, {"x": 1}), (1, {"x": 2})])
    assert r.status_code == 422
    r = submit(client, day, "a", 1, 2, [(3, {"x": 1})])
    assert r.status_code == 422  # 超出声明批数


def test_partial_then_complete_and_replay_uses_same_receipt(client, day):
    make_job(client, day, ["a", "b"])
    r = submit(client, day, "a", 1, 3, [(2, {"cdn-a": 10})])
    assert r.status_code == 200
    assert r.json()["status"] == "accepted"
    receipt = r.json()["attempt"]["receipt_ids"]["2"]

    # 原样重传: 回执不变, status=replayed, 不会覆盖
    r = submit(client, day, "a", 1, 3, [(2, {"cdn-a": 10})])
    assert r.status_code == 200
    assert r.json()["status"] == "replayed"
    assert r.json()["attempt"]["receipt_ids"]["2"] == receipt

    # 补上其余批次, 尝试才算齐全/交卷成功
    r = submit(client, day, "a", 1, 3, [(1, {"cdn-b": 1}), (3, {"cdn-a": 2})])
    assert r.status_code == 200
    assert r.json()["attempt"]["stored_batches"] == [1, 2, 3]


def test_changed_subtotal_for_same_batch_is_conflict_and_rolls_back(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 2, [(1, {"cdn": 5})])
    # 同一次请求里既有一个新的合法批次, 又有一个与小计冲突的批次:
    # 整单回滚, 新批次不得落库.
    r = submit(client, day, "a", 1, 2, [(2, {"x": 9}), (1, {"cdn": 7})])
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "batch_conflict"
    assert body["conflicting_batches"] == [1]
    r = submit(client, day, "a", 1, 2, [(2, {"x": 9})])
    assert r.status_code == 200
    assert r.json()["attempt"]["receipt_ids"]["2"]  # 说明之前那单确实回滚了


def test_batch_count_conflict_on_same_attempt(client, day):
    make_job(client, day, ["a", "b"])
    r = submit(client, day, "a", 1, 2, [(1, {"cdn": 5})])
    assert r.status_code == 200
    r = submit(client, day, "a", 1, 3, [(1, {"cdn": 5})])
    assert r.status_code == 409
    assert r.json()["error"] == "batch_count_conflict"


def test_site_dict_key_order_does_not_affect_replay(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 1, [(1, {"b": 2, "a": 1})])
    r = submit(client, day, "a", 1, 1, [(1, {"a": 1, "b": 2})])
    assert r.status_code == 200
    assert r.json()["status"] == "replayed"


def test_first_complete_attempt_wins_and_later_attempt_is_superseded(client, day):
    make_job(client, day, ["a", "b"])
    # 尝试 2 先到且先齐全 => 尝试 2 胜出
    r = submit(client, day, "a", 2, 1, [(1, {"cdn": 20})], node="node-2")
    assert r.json()["attempt"]["stored_batches"] == [1]
    r = submit(client, day, "a", 1, 1, [(1, {"cdn": 10})], node="node-1")
    assert r.status_code == 409
    assert r.json()["error"] == "attempt_superseded"
    assert r.json()["winner_attempt_no"] == 2


def test_incomplete_attempt_does_not_block_later_complete_attempt(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 2, [(1, {"cdn": 10})])  # 尝试 1 不齐全
    r = submit(client, day, "a", 2, 1, [(1, {"cdn": 20})])  # 尝试 2 齐全, 立即胜出
    assert r.status_code == 200
    assert r.json()["attempt"]["stored_batches"] == [1]
    # 尝试 1 再来补也不能翻盘
    r = submit(client, day, "a", 1, 2, [(2, {"cdn": 5})])
    assert r.status_code == 409
    assert r.json()["winner_attempt_no"] == 2


def test_winner_can_be_established_before_other_shards_finish(client, day):
    make_job(client, day, ["a", "b"])
    submit(client, day, "a", 1, 1, [(1, {"cdn": 10})])
    r = reduce(client, day, 2)
    assert r.status_code == 200
    assert r.json()["processed_batches"] == 1
    assert r.json()["day_complete"] is False
