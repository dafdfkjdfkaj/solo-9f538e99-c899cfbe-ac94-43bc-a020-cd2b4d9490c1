"""HTTP 层测试: 作业列表/详情、根路径跳转 /docs、错误体格式."""

from conftest import make_job, submit


def test_root_redirects_to_docs(client):
    r = client.get("/", follow_redirects=False)
    assert r.status_code in (307, 308)
    assert r.headers["location"].endswith("/docs")
    assert client.get("/docs").status_code == 200
    assert client.get("/openapi.json").status_code == 200


def test_job_list_and_detail(client, day):
    make_job(client, day, ["a", "b"])
    jobs = client.get("/jobs").json()["jobs"]
    assert jobs == [
        {"day": day, "shards": ["a", "b"], "created_at": jobs[0]["created_at"], "complete": False}
    ]
    detail = client.get(f"/jobs/{day}").json()
    assert detail["shards"] == ["a", "b"]
    assert detail["complete"] is False
    assert client.get("/jobs/2026-01-01").status_code == 404


def test_error_bodies_are_structured(client, day):
    make_job(client, day, ["a"])
    submit(client, day, "a", 1, 1, [(1, {"cdn": 5})])
    r = submit(client, day, "a", 1, 1, [(1, {"cdn": 6})])
    body = r.json()
    assert set(body) == {
        "error", "detail", "conflicting_batches",
        "expected_batch_count", "received_batch_count",
    }
    assert body["conflicting_batches"] == [1]

    r = submit(client, day, "a", 2, 1, [(1, {"cdn": 9})])
    assert r.json()["error"] == "attempt_superseded"
    assert r.json()["winner_attempt_no"] == 1


def test_bad_payloads_return_422_with_json(client, day):
    make_job(client, day, ["a"])
    r = submit(client, day, "a", 1, 2, [(1, {"cdn": -5})])
    assert r.status_code == 422
    assert r.json()["error"] == "invalid_request"
    r = client.post("/reduce", json={"day": day, "max_batches": 0})
    assert r.status_code == 422
    r = client.post("/attempts", json={"day": day, "shard": "a", "attempt_no": 0, "batch_count": 1, "batches": []})
    assert r.status_code == 422
