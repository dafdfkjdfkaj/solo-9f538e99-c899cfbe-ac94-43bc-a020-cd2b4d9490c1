from __future__ import annotations

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import create_app  # noqa: E402


@pytest.fixture()
def db_path(tmp_path):
    return str(tmp_path / "settlement.db")


@pytest.fixture()
def client(db_path):
    app = create_app(db_path)
    with TestClient(app) as c:
        yield c


@pytest.fixture()
def day():
    return "2026-11-22"


@pytest.fixture()
def day_obj(day):
    from datetime import date

    return date.fromisoformat(day)


def make_job(client, day, shards=("shard-1", "shard-2")):
    return client.post("/jobs", json={"day": day, "shards": list(shards)})


def submit(client, day, shard, attempt_no, batch_count, batches, node="node-a"):
    return client.post(
        "/attempts",
        json={
            "day": day,
            "shard": shard,
            "attempt_no": attempt_no,
            "batch_count": batch_count,
            "batches": [{"batch_no": no, "sites": sites} for no, sites in batches],
            "node": node,
        },
    )


def reduce(client, day, max_batches, shard=None):
    payload = {"day": day, "max_batches": max_batches}
    if shard is not None:
        payload["shard"] = shard
    return client.post("/reduce", json=payload)


def settlement(client, day, include_complete=False):
    return client.get(
        "/settlement", params={"day": day, "include_complete": include_complete}
    )
