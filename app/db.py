"""SQLite 持久化与归约状态机.

设计要点
--------
* 每个分片只有一个胜出尝试: 第一个"批次齐全且交卷成功"的尝试. 判定在
  ``BEGIN IMMEDIATE`` 写事务中完成, SQLite 的写串行化就是"第一个"的判定依据.
* 同一尝试的同一批号允许原样重传: 内容哈希一致则复用回执; 哈希不一致则整单
  回滚并报冲突.
* 批次正文 (sites_json) 在归约时与站点总量累加在同一事务中清除, 因此
  "计入小计"与"清除正文"一起生效; 提交/归约可随时重试, 进程被杀死后由
  SQLite 回滚未提交事务, 重启后从未归约的批次继续.
* ``reduced_at`` 是每批只计一次的闸门; 并发归约同一批时只有一个事务能把
  它从 NULL 改掉.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, Iterator, List, Sequence, Tuple

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    day        TEXT PRIMARY KEY,
    manifest   TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS shards (
    day               TEXT NOT NULL,
    shard             TEXT NOT NULL,
    position          INTEGER NOT NULL,
    winner_attempt_no INTEGER,
    winner_at         TEXT,
    PRIMARY KEY (day, shard),
    FOREIGN KEY (day) REFERENCES jobs(day) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS attempts (
    day          TEXT NOT NULL,
    shard        TEXT NOT NULL,
    attempt_no   INTEGER NOT NULL,
    node         TEXT NOT NULL,
    batch_count  INTEGER NOT NULL,
    created_at   TEXT NOT NULL,
    completed_at TEXT,
    PRIMARY KEY (day, shard, attempt_no),
    FOREIGN KEY (day, shard) REFERENCES shards(day, shard) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS batches (
    day          TEXT NOT NULL,
    shard        TEXT NOT NULL,
    attempt_no   INTEGER NOT NULL,
    batch_no     INTEGER NOT NULL,
    sites_json   TEXT,
    content_hash TEXT NOT NULL,
    receipt_id   TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    reduced_at   TEXT,
    PRIMARY KEY (day, shard, attempt_no, batch_no),
    FOREIGN KEY (day, shard, attempt_no)
        REFERENCES attempts(day, shard, attempt_no) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_batches_reduce
    ON batches(day, shard, attempt_no, reduced_at);

CREATE TABLE IF NOT EXISTS settlements (
    day   TEXT NOT NULL,
    site  TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    PRIMARY KEY (day, site)
);
"""


def now_iso() -> str:
    """单调可排序的 UTC 时间戳 (微秒精度)."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def canonical_sites(sites: Dict[str, int]) -> str:
    return json.dumps(sites, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def content_hash(sites: Dict[str, int]) -> str:
    return hashlib.sha256(canonical_sites(sites).encode("utf-8")).hexdigest()


def make_receipt_id(day: str, shard: str, attempt_no: int, batch_no: int, digest: str) -> str:
    raw = f"{day}|{shard}|{attempt_no}|{batch_no}|{digest}"
    return "rcpt_" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


# ---------------------------------------------------------------------------
# 错误类型
# ---------------------------------------------------------------------------


class StoreError(Exception):
    """存储层错误的基类."""


class JobNotFound(StoreError):
    def __init__(self, day: date):
        self.day = day
        super().__init__(f"日期 {day.isoformat()} 尚未开作业")


class ShardNotFound(StoreError):
    def __init__(self, day: date, shard: str):
        self.day = day
        self.shard = shard
        super().__init__(f"分片 {shard!r} 不在 {day.isoformat()} 的分片清单中")


class ManifestConflict(StoreError):
    def __init__(self, day: date):
        self.day = day
        super().__init__(f"{day.isoformat()} 已用不同的分片清单开过作业")


class BatchConflict(StoreError):
    def __init__(
        self,
        *,
        detail: str,
        conflicting_batches: Sequence[int],
        expected_batch_count: int,
        received_batch_count: int,
        code: str = "batch_conflict",
    ):
        self.detail = detail
        self.conflicting_batches = list(conflicting_batches)
        self.expected_batch_count = expected_batch_count
        self.received_batch_count = received_batch_count
        self.code = code
        super().__init__(detail)


class Superseded(StoreError):
    def __init__(self, winner_attempt_no: int):
        self.winner_attempt_no = winner_attempt_no
        self.detail = (
            f"该分片已采用首个批次齐全且交卷成功的尝试 {winner_attempt_no}, "
            "本次尝试不再采纳"
        )
        super().__init__(self.detail)


class ShardNotReady(StoreError):
    def __init__(self, day: date, shard: str):
        self.day = day
        self.shard = shard
        super().__init__(f"分片 {shard!r} 还没有批次齐全且交卷成功的尝试, 无法归约")


# ---------------------------------------------------------------------------
# 数据类 (与 HTTP 模型解耦)
# ---------------------------------------------------------------------------


@dataclass
class BatchInput:
    batch_no: int
    sites: Dict[str, int]


@dataclass
class SubmitOutcome:
    status: str  # accepted | replayed
    day: str
    shard: str
    attempt_no: int
    node: str
    batch_count: int
    stored_batches: List[int]
    receipt_ids: Dict[int, str]
    attempt_complete: bool
    is_winner: bool
    winner_attempt_no: int | None


@dataclass
class ReducedShardOutcome:
    shard: str
    attempt_no: int
    reduced_batches: List[int]
    remaining_batches: int
    complete: bool


@dataclass
class ReduceOutcome:
    day: str
    max_batches: int
    processed_batches: int
    shards: List[ReducedShardOutcome]
    day_complete: bool


@dataclass
class ShardStatusRow:
    shard: str
    state: str
    winner_attempt_no: int | None
    attempts_seen: int
    batches_declared: int | None
    batches_reduced: int | None
    batches_remaining: int | None
    note: str | None


@dataclass
class SettlementStatus:
    day: str
    complete: bool
    shards: List[ShardStatusRow]
    pending_shards: List[str]
    settlement: Dict[str, int] | None


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class Store:
    def __init__(self, path: str):
        self.path = path

    # -- 连接管理 ---------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,  # 等锁上限, 并发写入时避免立刻报 database is locked
            isolation_level=None,  # 事务由我们自己显式控制
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                # BEGIN IMMEDIATE 本身失败 (未进入事务) 时没有可回滚的事务.
                pass
            raise
        finally:
            conn.close()

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            yield conn
        finally:
            conn.close()

    def init(self) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
            if row is None:
                conn.execute(
                    "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            conn.execute("COMMIT")
        finally:
            conn.close()

    def schema_version(self) -> int:
        with self._read() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
            return int(row["value"]) if row else 0

    # -- 作业 -------------------------------------------------------------

    def create_job(self, day: date, shards: Sequence[str]) -> Tuple[Dict[str, Any], bool]:
        day_s = day.isoformat()
        manifest = json.dumps(list(shards), ensure_ascii=False)
        with self._write() as conn:
            row = conn.execute("SELECT manifest, created_at FROM jobs WHERE day=?", (day_s,)).fetchone()
            if row is not None:
                existing = json.loads(row["manifest"])
                # 清单按集合比较: 同一天的同一批分片换个顺序再开作业是幂等的,
                # 沿用首次落库的顺序 (归约按该顺序跨分片推进).
                if set(existing) != set(shards):
                    raise ManifestConflict(day)
                return (
                    {
                        "day": day_s,
                        "shards": existing,
                        "created_at": row["created_at"],
                        "created": False,
                    },
                    False,
                )
            created_at = now_iso()
            conn.execute(
                "INSERT INTO jobs(day, manifest, created_at) VALUES (?, ?, ?)",
                (day_s, manifest, created_at),
            )
            for position, shard in enumerate(shards):
                conn.execute(
                    "INSERT INTO shards(day, shard, position) VALUES (?, ?, ?)",
                    (day_s, shard, position),
                )
            return (
                {
                    "day": day_s,
                    "shards": list(shards),
                    "created_at": created_at,
                    "created": True,
                },
                True,
            )

    def _job_manifest(self, conn: sqlite3.Connection, day: date) -> List[str]:
        row = conn.execute("SELECT manifest FROM jobs WHERE day=?", (day.isoformat(),)).fetchone()
        if row is None:
            raise JobNotFound(day)
        return json.loads(row["manifest"])

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT day, manifest, created_at FROM jobs ORDER BY day"
            ).fetchall()
            result = []
            for row in rows:
                manifest = json.loads(row["manifest"])
                complete = self._complete_locked(conn, row["day"], manifest)
                result.append(
                    {
                        "day": row["day"],
                        "shards": manifest,
                        "created_at": row["created_at"],
                        "complete": complete,
                    }
                )
            return result

    def get_job(self, day: date) -> Dict[str, Any]:
        with self._read() as conn:
            row = conn.execute(
                "SELECT day, manifest, created_at FROM jobs WHERE day=?", (day.isoformat(),)
            ).fetchone()
            if row is None:
                raise JobNotFound(day)
            return {
                "day": row["day"],
                "shards": json.loads(row["manifest"]),
                "created_at": row["created_at"],
            }

    # -- 交卷 -------------------------------------------------------------

    def submit_attempt(
        self,
        *,
        day: date,
        shard: str,
        attempt_no: int,
        node: str,
        batch_count: int,
        batches: Iterable[BatchInput],
    ) -> SubmitOutcome:
        day_s = day.isoformat()
        batch_list = list(batches)
        with self._write() as conn:
            manifest = self._job_manifest(conn, day)
            if shard not in manifest:
                raise ShardNotFound(day, shard)
            shard_row = conn.execute(
                "SELECT winner_attempt_no FROM shards WHERE day=? AND shard=?",
                (day_s, shard),
            ).fetchone()
            winner = shard_row["winner_attempt_no"]
            if winner is not None and winner != attempt_no:
                raise Superseded(winner)

            attempt = conn.execute(
                "SELECT batch_count, node, completed_at FROM attempts "
                "WHERE day=? AND shard=? AND attempt_no=?",
                (day_s, shard, attempt_no),
            ).fetchone()
            if attempt is not None and attempt["batch_count"] != batch_count:
                raise BatchConflict(
                    detail=(
                        f"尝试 {attempt_no} 已声明批数 {attempt['batch_count']}, "
                        f"本次声明 {batch_count}"
                    ),
                    conflicting_batches=[],
                    expected_batch_count=attempt["batch_count"],
                    received_batch_count=batch_count,
                    code="batch_count_conflict",
                )

            if attempt is None:
                conn.execute(
                    "INSERT INTO attempts(day, shard, attempt_no, node, batch_count, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (day_s, shard, attempt_no, node, batch_count, now_iso()),
                )
                attempt_completed_at = None
            else:
                attempt_completed_at = attempt["completed_at"]

            receipts: Dict[int, str] = {}
            conflicts: List[int] = []
            new_batches = 0
            for batch in batch_list:
                digest = content_hash(batch.sites)
                existing = conn.execute(
                    "SELECT content_hash, receipt_id FROM batches "
                    "WHERE day=? AND shard=? AND attempt_no=? AND batch_no=?",
                    (day_s, shard, attempt_no, batch.batch_no),
                ).fetchone()
                if existing is not None:
                    if existing["content_hash"] != digest:
                        conflicts.append(batch.batch_no)
                    else:
                        receipts[batch.batch_no] = existing["receipt_id"]
                    continue
                receipt_id = make_receipt_id(day_s, shard, attempt_no, batch.batch_no, digest)
                conn.execute(
                    "INSERT INTO batches(day, shard, attempt_no, batch_no, sites_json, "
                    "content_hash, receipt_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        day_s,
                        shard,
                        attempt_no,
                        batch.batch_no,
                        canonical_sites(batch.sites),
                        digest,
                        receipt_id,
                        now_iso(),
                    ),
                )
                receipts[batch.batch_no] = receipt_id
                new_batches += 1

            if conflicts:
                raise BatchConflict(
                    detail=(
                        "同一尝试的同号批次小计与已存回执不一致: "
                        + ", ".join(str(n) for n in conflicts)
                    ),
                    conflicting_batches=conflicts,
                    expected_batch_count=batch_count,
                    received_batch_count=batch_count,
                )

            stored = [
                row["batch_no"]
                for row in conn.execute(
                    "SELECT batch_no FROM batches "
                    "WHERE day=? AND shard=? AND attempt_no=? ORDER BY batch_no",
                    (day_s, shard, attempt_no),
                ).fetchall()
            ]
            complete = len(stored) == batch_count
            now = now_iso()
            if complete and attempt_completed_at is None:
                conn.execute(
                    "UPDATE attempts SET completed_at=? "
                    "WHERE day=? AND shard=? AND attempt_no=?",
                    (now, day_s, shard, attempt_no),
                )
                attempt_completed_at = now
                if winner is None:
                    conn.execute(
                        "UPDATE shards SET winner_attempt_no=?, winner_at=? "
                        "WHERE day=? AND shard=?",
                        (attempt_no, now, day_s, shard),
                    )
                    winner = attempt_no
                    # 落败尝试的正文没有保留价值; 胜出后立即清掉, 只留尝试元数据.
                    conn.execute(
                        "DELETE FROM batches WHERE day=? AND shard=? AND attempt_no<>?",
                        (day_s, shard, attempt_no),
                    )

            status = "accepted" if new_batches or attempt is None else "replayed"
            return SubmitOutcome(
                status=status,
                day=day_s,
                shard=shard,
                attempt_no=attempt_no,
                node=attempt["node"] if attempt is not None else node,
                batch_count=batch_count,
                stored_batches=stored,
                receipt_ids=receipts,
                attempt_complete=complete,
                is_winner=(winner == attempt_no),
                winner_attempt_no=winner,
            )

    # -- 归约 -------------------------------------------------------------

    def _reduce_one_batch(self, day_s: str, shard: str, attempt_no: int, batch_no: int) -> bool:
        """在单个事务里: 累加站点小计 + 清除该批正文. 每批至多生效一次."""
        with self._write() as conn:
            row = conn.execute(
                "SELECT sites_json, reduced_at FROM batches "
                "WHERE day=? AND shard=? AND attempt_no=? AND batch_no=?",
                (day_s, shard, attempt_no, batch_no),
            ).fetchone()
            if row is None or row["reduced_at"] is not None:
                return False
            sites = json.loads(row["sites_json"]) if row["sites_json"] else {}
            cursor = conn.execute(
                "UPDATE batches SET reduced_at=?, sites_json=NULL "
                "WHERE day=? AND shard=? AND attempt_no=? AND batch_no=? AND reduced_at IS NULL",
                (now_iso(), day_s, shard, attempt_no, batch_no),
            )
            if cursor.rowcount != 1:  # pragma: no cover - 同一写事务内不可能
                return False
            for site, byte_count in sites.items():
                conn.execute(
                    "INSERT INTO settlements(day, site, bytes) VALUES (?, ?, ?) "
                    "ON CONFLICT(day, site) DO UPDATE SET bytes = bytes + excluded.bytes",
                    (day_s, site, byte_count),
                )
            return True

    def reduce(self, *, day: date, shard: str | None, max_batches: int) -> ReduceOutcome:
        day_s = day.isoformat()
        with self._read() as conn:
            manifest = self._job_manifest(conn, day)
            if shard is not None and shard not in manifest:
                raise ShardNotFound(day, shard)
            shard_rows = conn.execute(
                "SELECT shard, winner_attempt_no FROM shards WHERE day=? ORDER BY position",
                (day_s,),
            ).fetchall()
            winner_by_shard = {row["shard"]: row["winner_attempt_no"] for row in shard_rows}

        targets = [shard] if shard is not None else list(manifest)
        if shard is not None and winner_by_shard.get(shard) is None:
            raise ShardNotReady(day, shard)

        processed = 0
        results: List[ReducedShardOutcome] = []
        for target in targets:
            winner = winner_by_shard.get(target)
            if winner is None:
                continue
            if processed >= max_batches:
                break
            with self._read() as conn:
                candidates = [
                    row["batch_no"]
                    for row in conn.execute(
                        "SELECT batch_no FROM batches "
                        "WHERE day=? AND shard=? AND attempt_no=? AND reduced_at IS NULL "
                        "ORDER BY batch_no LIMIT ?",
                        (day_s, target, winner, max_batches - processed),
                    ).fetchall()
                ]
            reduced_now: List[int] = []
            for batch_no in candidates:
                if processed >= max_batches:
                    break
                if self._reduce_one_batch(day_s, target, winner, batch_no):
                    processed += 1
                    reduced_now.append(batch_no)
            remaining = self._remaining_batches(day_s, target, winner)
            results.append(
                ReducedShardOutcome(
                    shard=target,
                    attempt_no=winner,
                    reduced_batches=reduced_now,
                    remaining_batches=remaining,
                    complete=remaining == 0,
                )
            )
            if processed >= max_batches:
                break

        complete = self._day_complete(day_s, manifest)
        return ReduceOutcome(
            day=day_s,
            max_batches=max_batches,
            processed_batches=processed,
            shards=results,
            day_complete=complete,
        )

    def _remaining_batches(self, day_s: str, shard: str, attempt_no: int) -> int:
        with self._read() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM batches "
                "WHERE day=? AND shard=? AND attempt_no=? AND reduced_at IS NULL",
                (day_s, shard, attempt_no),
            ).fetchone()
            return int(row["n"])

    def _complete_locked(
        self, conn: sqlite3.Connection, day_s: str, manifest: Sequence[str]
    ) -> bool:
        for shard in manifest:
            row = conn.execute(
                "SELECT winner_attempt_no FROM shards WHERE day=? AND shard=?",
                (day_s, shard),
            ).fetchone()
            if row is None or row["winner_attempt_no"] is None:
                return False
            remaining = conn.execute(
                "SELECT COUNT(*) AS n FROM batches "
                "WHERE day=? AND shard=? AND attempt_no=? AND reduced_at IS NULL",
                (day_s, shard, row["winner_attempt_no"]),
            ).fetchone()["n"]
            if remaining:
                return False
        return True

    def _day_complete(self, day_s: str, manifest: Sequence[str]) -> bool:
        with self._read() as conn:
            return self._complete_locked(conn, day_s, manifest)

    # -- 查询 -------------------------------------------------------------

    def settlement(self, day: date) -> SettlementStatus:
        day_s = day.isoformat()
        with self._read() as conn:
            manifest = self._job_manifest(conn, day)
            rows: List[ShardStatusRow] = []
            complete = True
            for shard in manifest:
                shard_row = conn.execute(
                    "SELECT winner_attempt_no FROM shards WHERE day=? AND shard=?",
                    (day_s, shard),
                ).fetchone()
                attempts_seen = conn.execute(
                    "SELECT COUNT(*) AS n FROM attempts WHERE day=? AND shard=?",
                    (day_s, shard),
                ).fetchone()["n"]
                winner = shard_row["winner_attempt_no"] if shard_row else None
                if winner is None:
                    complete = False
                    rows.append(
                        ShardStatusRow(
                            shard=shard,
                            state="no_winner",
                            winner_attempt_no=None,
                            attempts_seen=int(attempts_seen),
                            batches_declared=None,
                            batches_reduced=None,
                            batches_remaining=None,
                            note="尚未出现批次齐全且交卷成功的尝试",
                        )
                    )
                    continue
                declared = conn.execute(
                    "SELECT batch_count FROM attempts "
                    "WHERE day=? AND shard=? AND attempt_no=?",
                    (day_s, shard, winner),
                ).fetchone()["batch_count"]
                reduced = conn.execute(
                    "SELECT COUNT(*) AS n FROM batches "
                    "WHERE day=? AND shard=? AND attempt_no=? AND reduced_at IS NOT NULL",
                    (day_s, shard, winner),
                ).fetchone()["n"]
                remaining = declared - reduced
                if remaining > 0:
                    complete = False
                    state = "pending" if reduced == 0 else "in_progress"
                    note = "胜出尝试已确定, 等待归约" if reduced == 0 else "归约进行中"
                else:
                    state = "complete"
                    note = None
                rows.append(
                    ShardStatusRow(
                        shard=shard,
                        state=state,
                        winner_attempt_no=int(winner),
                        attempts_seen=int(attempts_seen),
                        batches_declared=int(declared),
                        batches_reduced=int(reduced),
                        batches_remaining=int(remaining),
                        note=note,
                    )
                )

            totals: Dict[str, int] | None = None
            if complete:
                totals = {
                    row["site"]: int(row["bytes"])
                    for row in conn.execute(
                        "SELECT site, bytes FROM settlements WHERE day=? ORDER BY site",
                        (day_s,),
                    ).fetchall()
                }

            return SettlementStatus(
                day=day_s,
                complete=complete,
                shards=rows,
                pending_shards=[row.shard for row in rows if row.state != "complete"],
                settlement=totals,
            )
