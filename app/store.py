"""轮次内存状态与打包编排（asyncio 单进程）。

一致性要点
----------
* 每个轮次一把 ``lock`` 保护队列/包状态，一把 ``claim_lock`` 串行化领包编排，
  保证同一轮次任意时刻至多有一个“已交付未确认”的包（``outstanding``）。
* 领包时若已有 outstanding，直接返回原包（重领），不重新选样、不生成新包号。
* ack 只在确认号恰好等于当前 outstanding 包号时清除 outstanding 并释放样本名额；
  对已确认包的重复 ack 是幂等 no-op，不会触碰更新的 outstanding，也不推进包号。
* “未确认样本数”= 待打包队列样本数 + outstanding 包内样本数；
  ack 后该包样本才移出计数，形成生产端背压配额。
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .packing import Sample, build_package, select_combo

# 断连探测轮询间隔：等待期间按此时长切片检查客户端是否已断开，
# 既保证断连后 ~一个间隔内撤销领取，又不会频繁打扰 ASGI receive 通道。
DISCONNECT_POLL_INTERVAL = 0.05

# 断连探测回调：由 HTTP 层注入（FastAPI 的 Request.is_disconnected），
# 存储层不依赖具体 Web 框架；返回 True 表示封包前已收到断连通知。
DisconnectProbe = Callable[[], Awaitable[bool]]


# ---------------------------------------------------------------------------
# 领域异常（由 main 映射为 HTTP 响应）
# ---------------------------------------------------------------------------


class PackApiError(Exception):
    code: str = "pack_api_error"
    status_code: int = 400

    def __init__(self, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class RoundNotFound(PackApiError):
    code = "round_not_found"
    status_code = 404


class PackageNotFound(PackApiError):
    code = "package_not_found"
    status_code = 404


class DuplicateSample(PackApiError):
    code = "duplicate_sample_id"
    status_code = 409


class RoundAlreadyFinished(PackApiError):
    code = "round_finished"
    status_code = 409


class QuotaExceeded(PackApiError):
    code = "unconfirmed_quota_exceeded"
    status_code = 409


class SampleTooLong(PackApiError):
    code = "sample_too_long"
    status_code = 422


class ClaimEnded(Exception):
    """领包时轮次已结束且无待领包（HTTP 410）。"""

    def __init__(self, round_id: str, package_count: int, acked_count: int):
        self.round_id = round_id
        self.package_count = package_count
        self.acked_count = acked_count


class ClaimTemporarilyEmpty(Exception):
    """等待窗口内始终没有样本（HTTP 200 + status=empty）。"""

    def __init__(
        self,
        round_id: str,
        waited_ms: float,
        claim_wait_seconds: float,
        queued_samples: int = 0,
    ):
        self.round_id = round_id
        self.waited_ms = waited_ms
        self.claim_wait_seconds = claim_wait_seconds
        self.queued_samples = queued_samples


class ClaimClientDisconnected(Exception):
    """封包提交前探测到训练端已断连，本次领取撤销（不封包、不移样本）。

    断连发生在封包提交点之前：队列样本原样保留，claim_lock/round.lock
    随异常传播释放，其他在线请求可立即按原规则领包。若包已经封好
    （提交点之后才断连），则包作为已提交的未确认包保留，重领仍返回原包。
    """

    def __init__(self, round_id: str):
        self.round_id = round_id
        super().__init__(f"领包连接 {round_id!r} 在封包前断开，本次领取已撤销")


# ---------------------------------------------------------------------------
# 配置与运行时对象
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RoundConfig:
    pack_len: int
    min_tokens: int
    claim_wait_seconds: float
    max_unconfirmed_samples: int
    pad_token_id: int = 0


@dataclass
class Package:
    no: int
    round_id: str
    samples: list[Sample]
    payload: dict[str, Any]
    pack_len: int
    pad_token_id: int
    created_monotonic: float
    sealed_at_iso: str
    wait_ms: float
    acked: bool = False
    acked_at_iso: str | None = None
    reclaim_count: int = 0

    @property
    def sample_count(self) -> int:
        return len(self.samples)

    def to_response(self, replayed: bool) -> dict[str, Any]:
        return {
            **self.payload,
            "status": "package",
            "round_id": self.round_id,
            "package_no": self.no,
            "package_id": f"{self.round_id}-p{self.no:04d}",
            "replayed": replayed,
            "reclaim_count": self.reclaim_count,
            "pack_len": self.pack_len,
            "pad_token_id": self.pad_token_id,
            "wait_ms": round(self.wait_ms, 3),
            "sealed_at": self.sealed_at_iso,
            "sample_count": self.sample_count,
        }


@dataclass
class Round:
    id: str
    config: RoundConfig
    name: str | None = None
    created_at_iso: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    claim_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    cond: asyncio.Condition = field(init=False)

    queue: list[Sample] = field(default_factory=list)
    known_sample_ids: set[str] = field(default_factory=set)
    packages: dict[int, Package] = field(default_factory=dict)
    outstanding: Package | None = None
    finished: bool = False
    next_package_no: int = 1
    seq_counter: int = 0

    def __post_init__(self) -> None:
        # Condition 复用同一把锁，notify 必须在持有 lock 时调用。
        self.cond = asyncio.Condition(self.lock)

    def inflight_sample_count(self) -> int:
        return len(self.queue) + (len(self.outstanding.samples) if self.outstanding else 0)

    def info(self) -> dict[str, Any]:
        queued_tokens = sum(s.length for s in self.queue)
        acked = sum(1 for p in self.packages.values() if p.acked)
        return {
            "round_id": self.id,
            "name": self.name,
            "pack_len": self.config.pack_len,
            "min_tokens": self.config.min_tokens,
            "claim_wait_seconds": self.config.claim_wait_seconds,
            "max_unconfirmed_samples": self.config.max_unconfirmed_samples,
            "pad_token_id": self.config.pad_token_id,
            "finished": self.finished,
            "created_at": self.created_at_iso,
            "queued_samples": len(self.queue),
            "queued_token_count": queued_tokens,
            "package_count": len(self.packages),
            "acked_package_count": acked,
            "outstanding_package_no": self.outstanding.no if self.outstanding else None,
            "inflight_sample_count": self.inflight_sample_count(),
            "unconfirmed_sample_limit": self.config.max_unconfirmed_samples,
        }


class RoundStore:
    """进程内轮次存储（单训练端场景，单 uvicorn 进程即可）。"""

    def __init__(self) -> None:
        self._rounds: dict[str, Round] = {}
        self._registry_lock = asyncio.Lock()

    async def create_round(
        self,
        config: RoundConfig,
        round_id: str | None = None,
        name: str | None = None,
    ) -> Round:
        rid = round_id or f"r{uuid.uuid4().hex[:12]}"
        async with self._registry_lock:
            if rid in self._rounds:
                raise PackApiError(
                    f"轮次 {rid!r} 已存在",
                    code="round_id_conflict",
                    status_code=409,
                )
            round_obj = Round(id=rid, config=config, name=name)
            self._rounds[rid] = round_obj
        return round_obj

    def get_round(self, round_id: str) -> Round:
        round_obj = self._rounds.get(round_id)
        if round_obj is None:
            raise RoundNotFound(f"轮次 {round_id!r} 不存在", {"round_id": round_id})
        return round_obj

    def list_rounds(self) -> list[dict[str, Any]]:
        return [r.info() for r in sorted(self._rounds.values(), key=lambda r: r.created_at_iso)]

    # ------------------------------------------------------------------
    # 生产端
    # ------------------------------------------------------------------

    async def add_sample(
        self,
        round_id: str,
        sample_id: str | None,
        token_ids: list[int],
    ) -> dict[str, Any]:
        round_obj = self.get_round(round_id)
        async with round_obj.lock:
            if round_obj.finished:
                raise RoundAlreadyFinished(
                    "轮次已报送完成，不能再提交样本",
                    {"round_id": round_id},
                )

            round_obj.seq_counter += 1
            seq = round_obj.seq_counter
            sid = sample_id or f"auto-{seq}"

            if sid in round_obj.known_sample_ids:
                raise DuplicateSample(
                    f"样本编号 {sid!r} 在轮次 {round_id!r} 中已存在",
                    {"round_id": round_id, "sample_id": sid},
                )

            length = len(token_ids)
            if length > round_obj.config.pack_len:
                raise SampleTooLong(
                    f"样本 {sid!r} 长度 {length} 超过填包长 "
                    f"{round_obj.config.pack_len}（样本须整条入包）",
                    {
                        "round_id": round_id,
                        "sample_id": sid,
                        "sample_length": length,
                        "pack_len": round_obj.config.pack_len,
                    },
                )

            inflight = round_obj.inflight_sample_count()
            limit = round_obj.config.max_unconfirmed_samples
            if inflight + 1 > limit:
                raise QuotaExceeded(
                    f"未确认样本数上限 {limit} 已达（当前 {inflight}），拒收新样本；"
                    "请训练端凭包号确认后再提交",
                    {
                        "round_id": round_id,
                        "limit": limit,
                        "current_inflight": inflight,
                        "attempted_sample_id": sid,
                    },
                )

            sample = Sample(sample_id=sid, seq=seq, token_ids=tuple(token_ids))
            round_obj.queue.append(sample)
            round_obj.known_sample_ids.add(sid)
            # 唤醒正在凑包等待的领包请求；等待期间照常接样。
            round_obj.cond.notify_all()

            return {
                "status": "accepted",
                "round_id": round_id,
                "sample_id": sid,
                "seq": seq,
                "length": length,
                "queued_samples": len(round_obj.queue),
                "inflight_sample_count": round_obj.inflight_sample_count(),
                "max_unconfirmed_samples": limit,
            }

    async def finish_round(self, round_id: str) -> dict[str, Any]:
        round_obj = self.get_round(round_id)
        async with round_obj.lock:
            already = round_obj.finished
            round_obj.finished = True
            round_obj.cond.notify_all()
            info = round_obj.info()
        info["already_finished"] = already
        return info

    # ------------------------------------------------------------------
    # 训练端：领包 / 重领 / 确认
    # ------------------------------------------------------------------

    @staticmethod
    async def _probe_disconnected(probe: DisconnectProbe | None) -> bool:
        """非阻塞式断连复查；探测回调缺失或报错时按“未断连”处理。"""
        if probe is None:
            return False
        try:
            return bool(await probe())
        except Exception:  # 探测通道异常不得阻断正常领包流程
            return False

    async def _wait_cond_or_disconnect(
        self,
        cond: asyncio.Condition,
        timeout: float,
        probe: DisconnectProbe | None,
    ) -> str:
        """在 Condition 上等待唤醒，直到超时；等待期间切片探测断连。

        返回值：
        * ``"notify"``：cond 被 notify（或伪唤醒），调用方回主循环重新选样/判定；
        * ``"timeout"``：预算耗尽，调用方按 deadline 走到时限封包/暂空分支；
        * ``"disconnect"``：封包前收到断连通知，调用方撤销本次领取。

        切片等待（每 ``DISCONNECT_POLL_INTERVAL`` 秒）保证断连后最迟一个
        轮询间隔内被发现并释放 claim_lock，不会让断连请求占着编排锁等满窗口。
        每次 ``wait_for(cond.wait(), ...)`` 超时取消后，``Condition.wait``
        的 finally 会重新取得底层锁，因此回到调用方时锁状态与进入时一致。
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return "timeout"
            if await self._probe_disconnected(probe):
                return "disconnect"
            slice_timeout = (
                min(DISCONNECT_POLL_INTERVAL, remaining)
                if probe is not None
                else remaining
            )
            try:
                await asyncio.wait_for(cond.wait(), timeout=slice_timeout)
            except asyncio.TimeoutError:
                # 切片到点（无探测时即整段超时）：回循环重判 deadline 与断连。
                continue
            return "notify"

    async def claim(
        self,
        round_id: str,
        *,
        is_disconnected: DisconnectProbe | None = None,
    ) -> dict[str, Any]:
        round_obj = self.get_round(round_id)
        loop = asyncio.get_running_loop()

        # 计时起点是“服务收到本条请求”的时刻，且早于 claim_lock 排队：
        # 最长等待预算与暂空/封包 wait_ms 都从这里算起，排队耗时计入等待。
        # 因此多条请求同时空轮领包时，后到请求拿到锁后只消费剩余预算，
        # 不会“排完队再等一个完整窗口”。
        received_at = loop.time()
        deadline = received_at + round_obj.config.claim_wait_seconds

        # claim_lock 串行化同一轮的领包编排，避免两个并发 claim 各封一个包。
        async with round_obj.claim_lock:
            # 已有未确认包：重领原包，不重新选样、不生成新包号。
            # 封包是提交点：已封好的包不受后续断连影响，重领永远返回原包。
            async with round_obj.lock:
                if round_obj.outstanding is not None:
                    pkg = round_obj.outstanding
                    pkg.reclaim_count += 1
                    return pkg.to_response(replayed=True)

            # cond 复用 round_obj.lock；wait 期间释放锁，样本提交可进入。
            async with round_obj.cond:
                while True:
                    # 拿到编排权后先复查：可能在 claim_lock 排队期间客户端已断开。
                    if await self._probe_disconnected(is_disconnected):
                        raise ClaimClientDisconnected(round_id)

                    # 防御性复查（claim_lock 已保证编排串行）。
                    if round_obj.outstanding is not None:
                        pkg = round_obj.outstanding
                        pkg.reclaim_count += 1
                        return pkg.to_response(replayed=True)

                    if not round_obj.queue:
                        if round_obj.finished:
                            raise ClaimEnded(
                                round_id,
                                len(round_obj.packages),
                                sum(1 for p in round_obj.packages.values() if p.acked),
                            )
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            # waited_ms 从收到请求算起，包含 claim_lock 排队时间。
                            raise ClaimTemporarilyEmpty(
                                round_id,
                                waited_ms=(loop.time() - received_at) * 1000.0,
                                claim_wait_seconds=round_obj.config.claim_wait_seconds,
                                queued_samples=len(round_obj.queue),
                            )
                        outcome = await self._wait_cond_or_disconnect(
                            round_obj.cond, remaining, is_disconnected
                        )
                        if outcome == "disconnect":
                            raise ClaimClientDisconnected(round_id)
                        continue

                    combo = select_combo(round_obj.queue, round_obj.config.pack_len)
                    real_tokens = sum(s.length for s in combo)
                    padding = round_obj.config.pack_len - real_tokens
                    now = loop.time()

                    seal_by_target = real_tokens >= round_obj.config.min_tokens
                    seal_by_full = padding == 0
                    seal_by_finish = round_obj.finished
                    seal_by_timeout = now >= deadline

                    if not (seal_by_target or seal_by_full or seal_by_finish or seal_by_timeout):
                        remaining = deadline - now
                        if remaining <= 0:
                            pass  # 到时限，用当前最优组合封包
                        else:
                            # 未达期望量：等新样本；notify 后回到循环重新选组合。
                            outcome = await self._wait_cond_or_disconnect(
                                round_obj.cond, remaining, is_disconnected
                            )
                            if outcome == "disconnect":
                                raise ClaimClientDisconnected(round_id)
                            continue

                    # 封包提交点前的最后一次断连复查：此刻之前收到断连通知就
                    # 撤销本次领取（不删队列、不建包、不置 outstanding）；
                    # 此后的移除样本/建包是无 await 的同步提交段，一旦执行，
                    # 包即成为“已封好的未确认包”，断连也不影响其重领与确认。
                    if await self._probe_disconnected(is_disconnected):
                        raise ClaimClientDisconnected(round_id)

                    # 封包：从队列移除入选样本。
                    chosen_ids = {s.sample_id for s in combo}
                    round_obj.queue = [
                        s for s in round_obj.queue if s.sample_id not in chosen_ids
                    ]

                    package_no = round_obj.next_package_no
                    round_obj.next_package_no += 1

                    built = build_package(
                        combo,
                        pack_len=round_obj.config.pack_len,
                        pad_token_id=round_obj.config.pad_token_id,
                    )
                    payload = built.to_dict()

                    wait_ms = (loop.time() - received_at) * 1000.0
                    package = Package(
                        no=package_no,
                        round_id=round_id,
                        samples=combo,
                        payload=payload,
                        pack_len=round_obj.config.pack_len,
                        pad_token_id=round_obj.config.pad_token_id,
                        created_monotonic=time.monotonic(),
                        sealed_at_iso=datetime.now(timezone.utc).isoformat(),
                        wait_ms=wait_ms,
                    )

                    round_obj.packages[package_no] = package
                    round_obj.outstanding = package
                    return package.to_response(replayed=False)

    async def ack(self, round_id: str, package_no: int) -> dict[str, Any]:
        round_obj = self.get_round(round_id)
        async with round_obj.lock:
            package = round_obj.packages.get(package_no)
            if package is None:
                raise PackageNotFound(
                    f"包号 {package_no} 在轮次 {round_id!r} 中不存在",
                    {"round_id": round_id, "package_no": package_no},
                )

            current = round_obj.outstanding
            if current is not None and current.no == package_no:
                # 首次确认当前未确认包：释放该包样本名额。
                package.acked = True
                package.acked_at_iso = datetime.now(timezone.utc).isoformat()
                round_obj.outstanding = None
                return {
                    "status": "acknowledged",
                    "round_id": round_id,
                    "package_no": package_no,
                    "duplicate": False,
                    "advanced": True,
                    "released_sample_count": package.sample_count,
                    "inflight_sample_count": round_obj.inflight_sample_count(),
                    "outstanding_package_no": None,
                }

            # 重复确认（包已确认，或确认的是历史包）：不推进、不释放、不动当前包。
            return {
                "status": "acknowledged",
                "round_id": round_id,
                "package_no": package_no,
                "duplicate": True,
                "advanced": False,
                "released_sample_count": 0,
                "inflight_sample_count": round_obj.inflight_sample_count(),
                "outstanding_package_no": current.no if current is not None else None,
            }

    async def get_package(self, round_id: str, package_no: int) -> dict[str, Any]:
        round_obj = self.get_round(round_id)
        package = round_obj.packages.get(package_no)
        if package is None:
            raise PackageNotFound(
                f"包号 {package_no} 在轮次 {round_id!r} 中不存在",
                {"round_id": round_id, "package_no": package_no},
            )
        return package.to_response(replayed=False)
