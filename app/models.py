"""Pydantic 请求/响应模型.

约定:
- 站点标识为 1..256 字符的字符串, 小计为非负整数字节数.
- 分片由 (day, shard) 唯一确定; 一个分片下可以有多个尝试 (attempt), 尝试号必须是
  正整数; 一个尝试由 batch_count 个批次 (batch) 组成, 批号从 1 连续递增.
- 批次内容按站点字典的 JSON 规范化 (键排序) 后取哈希, 用于判断"原样重传".
"""

from __future__ import annotations

from datetime import date
from typing import Annotated, Dict, List, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

SiteName = Annotated[str, Field(min_length=1, max_length=256)]
Bytes = Annotated[int, Field(ge=0, le=2**63 - 1)]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class BatchPayload(StrictModel):
    """一次上传中的单个批次."""

    batch_no: Annotated[int, Field(ge=1)]
    sites: Dict[SiteName, Bytes] = Field(
        default_factory=dict,
        description="本批各站点的回源字节小计; 允许为空批次",
    )


class AttemptSubmission(StrictModel):
    """计算节点上传的一次尝试的全部批次."""

    day: date = Field(description="日志分片所属日期 (UTC)")
    shard: Annotated[str, Field(min_length=1, max_length=256)]
    attempt_no: Annotated[int, Field(ge=1, description="尝试号, 从 1 开始")]
    batch_count: Annotated[int, Field(ge=1, description="交卷时声明的批数")]
    batches: List[BatchPayload] = Field(
        min_length=1,
        description=(
            "本次上传的批次, 批号必须落在 1..batch_count 且在同一次请求内不重复. "
            "允许分批上传, 也可以重传已上传过的批号 (内容一致则复用回执). "
            "当 1..batch_count 全部到齐即视为批次齐全、交卷成功."
        ),
    )
    node: Annotated[str, Field(default="unknown", min_length=1, max_length=256)] = (
        "unknown"
    )

    @model_validator(mode="after")
    def _check_batches(self) -> "AttemptSubmission":
        seen: set[int] = set()
        for batch in self.batches:
            if batch.batch_no in seen:
                raise ValueError(f"重复的批号: {batch.batch_no}")
            seen.add(batch.batch_no)
        extra = sorted(seen - set(range(1, self.batch_count + 1)))
        if extra:
            raise ValueError(f"批号超出 1..{self.batch_count}: {extra}")
        return self


class JournalManifest(StrictModel):
    """归约作业的分片清单, 与 /docs 中列出的当天日志分片对应."""

    day: date
    shards: List[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        min_length=1, description="当天的日志分片清单, 至少一个"
    )

    @model_validator(mode="after")
    def _check_shards(self) -> "JournalManifest":
        if len(set(self.shards)) != len(self.shards):
            raise ValueError("分片清单中存在重复分片")
        return self


class AttemptAccepted(StrictModel):
    """上传回执."""

    day: date
    shard: str
    attempt_no: int
    batch_count: int
    stored_batches: List[int] = Field(description="该尝试目前已到齐的批号 (含复用回执)")
    receipt_ids: Dict[str, str] = Field(description="本次涉及批号 (字符串) -> 回执 id")
    accepted: bool = Field(description="True 表示本次有新批次落库, False 表示全部原样重放")
    attempt_complete: bool = Field(description="1..batch_count 是否已全部到齐 (交卷成功)")
    is_winner: bool = Field(description="该尝试当前是否为该分片的采用尝试")
    winner_attempt_no: int | None = Field(description="该分片当前采用的尝试号")


class SubmitResult(StrictModel):
    """POST /attempts 的成功响应."""

    status: Literal["accepted", "replayed"]
    attempt: AttemptAccepted


class ShardStatus(StrictModel):
    shard: str
    state: Literal["no_winner", "pending", "in_progress", "complete"] = Field(
        description="no_winner=尚无齐全交卷的尝试; pending=胜出待归约; "
        "in_progress=归约中; complete=已全部归约"
    )
    winner_attempt_no: int | None = None
    attempts_seen: int
    batches_declared: int | None = None
    batches_reduced: int | None = None
    batches_remaining: int | None = None
    note: str | None = None


class SettlementQuery(StrictModel):
    """GET /settlement 的响应.

    未全部完成时 settlement 为 null, 只列出尚未归约完的分片; 全部完成时
    complete 为 true 并给出各站点结算总量.
    """

    day: date
    complete: bool
    shards: List[ShardStatus]
    pending_shards: List[str] = Field(description="尚未归约完的分片 (含未上传的)")
    settlement: Dict[SiteName, Bytes] | None = None


class JobInfo(StrictModel):
    day: date
    shards: List[str]
    created_at: str
    complete: bool | None = None


class JobList(StrictModel):
    jobs: List[JobInfo]


class JobCreated(StrictModel):
    day: date
    shards: List[str]
    created_at: str
    created: bool = Field(description="True=新建作业, False=幂等返回已存在的作业")


class ErrorBody(StrictModel):
    """统一错误体."""

    error: str = Field(description="机器可读错误码")
    detail: str
    conflicting_batches: List[int] | None = None
    expected_batch_count: int | None = None
    received_batch_count: int | None = None
    winner_attempt_no: int | None = None


class ReduceRequest(StrictModel):
    day: date
    max_batches: Annotated[int, Field(ge=1, le=1000, description="本次最多处理的批数")]
    shard: str | None = Field(
        default=None,
        max_length=256,
        description="只归约指定分片; 省略时按清单顺序跨分片归约",
    )


class ReducedShard(StrictModel):
    shard: str
    attempt_no: int
    reduced_batches: List[int] = Field(description="本次新计入并已清除正文的批号")
    remaining_batches: int
    shard_complete: bool


class ReduceResponse(StrictModel):
    day: date
    max_batches: int
    processed_batches: int = Field(description="本次实际处理的批数, 不会超过 max_batches")
    day_complete: bool
    shards: List[ReducedShard]

