"""GET /rounds/{round_id}/claim 修复回归测试。

覆盖本次修复的三条主线：

1. 并发暂空：多条空轮 claim 同时到达时，最长等待从服务收到各条请求算起，
   暂空回执的 waited_ms 包含 claim_lock 排队时间，整批只花一个窗口；
2. 断连撤销：封包提交点前探测到客户端断连 -> 抛 ClaimClientDisconnected，
   不删队列、不建包、不置 outstanding；之后在线请求照常领包，重领返回原包，
   ack 才释放名额；
3. 真实 uvicorn + 裸 TCP 断连：断开唯一领包连接后交样，旧协程不得封包，
   新连接领出 1 号包并重领/确认闭环。
"""

from __future__ import annotations

import asyncio
import socket
import threading
import time
import uuid
from contextlib import contextmanager

import httpx
import pytest
import uvicorn

from app.main import app
from app.store import (
    ClaimClientDisconnected,
    RoundConfig,
    RoundStore,
)


def new_round_id(prefix: str = "fix") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


# ---------------------------------------------------------------------------
# 1) 并发暂空：预算从“收到请求”算起，排队计入 waited_ms
# ---------------------------------------------------------------------------


def test_concurrent_empty_claims_budget_includes_queue():
    async def scenario() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            rid = new_round_id("timing")
            wait = 0.6
            r = await ac.post("/rounds", json={
                "round_id": rid,
                "pack_len": 16,
                "min_tokens": 8,
                "claim_wait_seconds": wait,
                "max_unconfirmed_samples": 10,
            })
            assert r.status_code == 200, r.text

            loop = asyncio.get_running_loop()

            async def one(idx: int):
                t0 = loop.time()
                resp = await ac.get(f"/rounds/{rid}/claim")
                return idx, resp, loop.time() - t0

            wall0 = loop.time()
            results = await asyncio.gather(*[one(i) for i in range(4)])
            wall = loop.time() - wall0

            # 修复前：claim_lock 串行 + 起点在拿锁之后，墙钟 ≈ 4*W=2.4s，
            # 后到请求各自再等一个完整窗口；修复后整批 ≈ W。
            assert wall < wait + 1.0, f"整批墙钟 {wall:.2f}s 异常（修复前约 {4 * wait}s）"

            for idx, resp, elapsed in results:
                assert resp.status_code == 200, resp.text
                body = resp.json()
                assert body["status"] == "empty"
                waited_s = body["waited_ms"] / 1000.0
                # 每条请求的 waited_ms 都从自身进入服务算起，覆盖完整预算
                # （后到者包含 claim_lock 排队），并与客户端实测耗时同量级。
                assert waited_s >= wait - 0.25, (idx, body["waited_ms"])
                assert abs(waited_s - elapsed) < 0.6, (idx, waited_s, elapsed)
                assert elapsed < wait + 0.8, (idx, elapsed)

            info = (await ac.get(f"/rounds/{rid}")).json()
            assert info["package_count"] == 0
            assert info["queued_samples"] == 0
            assert info["outstanding_package_no"] is None

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 2) 存储层：断连探测 -> 撤销领取；在线续领 -> 原包重领 -> ack 释放
# ---------------------------------------------------------------------------


class Probe:
    """可控断连探测：记录调用次数，可随时置位 disconnected。"""

    def __init__(self, disconnected: bool = False, fail: bool = False):
        self.disconnected = disconnected
        self.fail = fail
        self.calls = 0

    async def __call__(self) -> bool:
        self.calls += 1
        if self.fail:
            raise RuntimeError("probe channel broken")
        return self.disconnected


def test_disconnected_while_waiting_revokes_claim_and_later_claim_wins():
    async def scenario() -> None:
        store = RoundStore()
        rid = new_round_id("disc-store")
        await store.create_round(
            RoundConfig(
                pack_len=32,
                min_tokens=30,          # 队首 A(6) 远不够 -> 进入等待
                claim_wait_seconds=1.0,
                max_unconfirmed_samples=16,
            ),
            round_id=rid,
        )
        await store.add_sample(rid, "d-A", [1] * 6)

        probe = Probe(disconnected=False)
        claim_task = asyncio.create_task(store.claim(rid, is_disconnected=probe))

        # 等 claim 进入切片等待（探测被调用过）。
        for _ in range(100):
            if probe.calls > 0:
                break
            await asyncio.sleep(0.01)
        assert probe.calls > 0

        probe.disconnected = True
        with pytest.raises(ClaimClientDisconnected):
            await claim_task

        round_obj = store.get_round(rid)
        assert [s.sample_id for s in round_obj.queue] == ["d-A"]
        assert round_obj.packages == {}
        assert round_obj.outstanding is None
        # claim_lock 已随异常释放：新一轮领取可立即进入。

        # 断连后生产端照常交来 d-B(24)，与 d-A 合计 30 达到 min_tokens。
        await store.add_sample(rid, "d-B", [2] * 24)

        pkg = await store.claim(rid)  # 在线新请求，无断连探测
        assert pkg["status"] == "package"
        assert pkg["package_no"] == 1
        assert [s["sample_id"] for s in pkg["samples"]] == ["d-A", "d-B"]
        assert pkg["replayed"] is False

        # 已封好的未确认包：重领仍返回原包号与包体。
        replay = await store.claim(rid)
        assert replay["package_no"] == 1
        assert replay["replayed"] is True
        assert replay["token_ids"] == pkg["token_ids"]
        assert replay["reclaim_count"] == 1

        ack = await store.ack(rid, 1)
        assert ack["advanced"] is True and ack["released_sample_count"] == 2
        assert ack["inflight_sample_count"] == 0
        assert store.get_round(rid).outstanding is None

    asyncio.run(scenario())


def test_disconnect_at_pre_seal_checkpoint_revokes_without_package():
    """探测在循环顶为 False、在封包提交点前为 True：必须撤销且不封包。"""

    async def scenario() -> None:
        store = RoundStore()
        rid = new_round_id("disc-seal")
        await store.create_round(
            RoundConfig(pack_len=32, min_tokens=30, claim_wait_seconds=1.0,
                        max_unconfirmed_samples=16),
            round_id=rid,
        )
        await store.add_sample(rid, "a", [1] * 6)
        await store.add_sample(rid, "b", [2] * 24)  # 组合已满足封包条件

        class FlipProbe(Probe):
            async def __call__(self) -> bool:
                self.calls += 1
                # 第 1 次=循环顶复查（未断）；第 2 次=封包前复查（已断）。
                return self.calls >= 2

        with pytest.raises(ClaimClientDisconnected):
            await store.claim(rid, is_disconnected=FlipProbe())

        round_obj = store.get_round(rid)
        assert len(round_obj.queue) == 2
        assert round_obj.packages == {}
        assert round_obj.outstanding is None

    asyncio.run(scenario())


def test_probe_error_does_not_block_claim():
    """断连探测通道异常时按“未断连”处理，正常封包不受影响。"""

    async def scenario() -> None:
        store = RoundStore()
        rid = new_round_id("probe-err")
        await store.create_round(
            RoundConfig(pack_len=8, min_tokens=1, claim_wait_seconds=0.05,
                        max_unconfirmed_samples=4),
            round_id=rid,
        )
        await store.add_sample(rid, "x", [1, 2, 3])
        pkg = await store.claim(rid, is_disconnected=Probe(fail=True))
        assert pkg["package_no"] == 1
        assert [s["sample_id"] for s in pkg["samples"]] == ["x"]

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 3) 真实 uvicorn（线程内独立事件循环）+ 裸 TCP 断连端到端
# ---------------------------------------------------------------------------


def _free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


@contextmanager
def live_server():
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, name="pytest-uvicorn", daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 15
        while not server.started and time.monotonic() < deadline:
            time.sleep(0.02)
        assert server.started, "uvicorn 测试服务启动超时"
        base = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                with httpx.Client(timeout=1) as c:
                    if c.get(f"{base}/healthz").status_code == 200:
                        break
            except httpx.HTTPError:
                time.sleep(0.05)
        else:
            raise RuntimeError("健康检查失败")
        yield base
    finally:
        server.should_exit = True
        thread.join(timeout=8)


def _raw_claim_and_close(base: str, rid: str, hold: float) -> None:
    parsed = httpx.URL(base)
    sock = socket.create_connection(("127.0.0.1", parsed.port), timeout=10)
    try:
        sock.sendall(
            f"GET /rounds/{rid}/claim HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{parsed.port}\r\n\r\n".encode("ascii")
        )
        time.sleep(hold)
    finally:
        sock.close()  # 训练端断开唯一领包连接（FIN）


def test_live_disconnect_then_submit_reclaim_and_ack():
    with live_server() as base:
        with httpx.Client(base_url=base, timeout=10) as ac:
            rid = f"live-disc-{uuid.uuid4().hex[:10]}"
            r = ac.post("/rounds", json={
                "round_id": rid,
                "pack_len": 32,
                "min_tokens": 30,
                "claim_wait_seconds": 0.8,
                "max_unconfirmed_samples": 16,
            })
            assert r.status_code == 200, r.text

            t0 = time.monotonic()
            _raw_claim_and_close(base, rid, hold=0.3)
            # 服务端 50ms 切片轮询发现断连并撤销，留足调度余量。
            time.sleep(0.35)

            assert ac.post(f"/rounds/{rid}/samples",
                           json={"sample_id": "d-A", "token_ids": [1] * 6}).status_code == 200
            assert ac.post(f"/rounds/{rid}/samples",
                           json={"sample_id": "d-B", "token_ids": [2] * 24}).status_code == 200

            # 越过被撤销旧 claim 的原始 deadline（0.8s）并留余量。
            wait_left = (t0 + 0.8 + 0.5) - time.monotonic()
            if wait_left > 0:
                time.sleep(wait_left)

            info = ac.get(f"/rounds/{rid}").json()
            assert info["package_count"] == 0, info
            assert info["queued_samples"] == 2, info
            assert info["outstanding_package_no"] is None, info

            # 其他在线请求按原规则领包：组合达标，立即封 1 号包。
            pkg = ac.get(f"/rounds/{rid}/claim").json()
            assert pkg["package_no"] == 1
            assert pkg["replayed"] is False
            assert [s["sample_id"] for s in pkg["samples"]] == ["d-A", "d-B"]

            # 原包重领。
            replay = ac.get(f"/rounds/{rid}/claim").json()
            assert replay["package_no"] == 1
            assert replay["replayed"] is True
            assert replay["token_ids"] == pkg["token_ids"]

            ack = ac.post(f"/rounds/{rid}/packages/1/ack").json()
            assert ack["advanced"] is True
            assert ack["released_sample_count"] == 2
            assert ack["inflight_sample_count"] == 0

            assert ac.post(f"/rounds/{rid}/finish").status_code == 200
            ended = ac.get(f"/rounds/{rid}/claim")
            assert ended.status_code == 410
            assert ended.json()["status"] == "ended"
