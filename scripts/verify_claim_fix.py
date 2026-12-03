#!/usr/bin/env python3
"""GET /rounds/{round_id}/claim 修复复测脚本（仅 Python 标准库）。

覆盖题目要求的三条复测主线：

  A. 并发暂空：N 条空轮 claim 同时到达。修复后最长等待从“服务收到各条
     请求”时算起，暂空回执的 waited_ms 包含 claim_lock 排队时间；
     整批墙钟 ≈ 一个等待窗口，而不是 N 个窗口。
  B. 断连后交样：唯一一条领包连接在等待期间被训练端断开（真实 TCP FIN）。
     服务在封包前收到断连通知即撤销本次领取（不封包、样本留队、释放
     claim_lock）；断连之后生产端照常交样，越过原等待 deadline 后队列
     样本仍在、包数为 0。
  C. 原包重领：其他在线请求按原规则领走队列样本并封包；未确认期间重领
     返回同一包号、同一包体（replayed=true）；ack 后才释放样本名额；
     最后 finish 后 claim 区分 410 ended。

用法：
    python scripts/verify_claim_fix.py [BASE_URL]
        给 BASE_URL（如 http://127.0.0.1:8000）时打已运行的服务；
        不给时脚本自行用当前解释器在 127.0.0.1:${PORT:-8090} 拉起
        uvicorn（与 Dockerfile CMD 相同的启动命令），日志在
        /tmp/pack-verify-<port>.log，结束自动关停。

退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FAILURES: list[str] = []
CHECKS = 0


def check(condition: bool, message: str, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {message}" + (f" | {detail}" if detail else ""))
    if not condition:
        FAILURES.append(message)


def title(text: str) -> None:
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def call(base: str, method: str, path: str, payload: dict | None = None,
         timeout: float = 20.0) -> tuple[int, dict]:
    url = base.rstrip("/") + path
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def create_round(base: str, rid: str, **overrides) -> dict:
    body = {
        "round_id": rid,
        "pack_len": 32,
        "min_tokens": 30,
        "claim_wait_seconds": 1.0,
        "max_unconfirmed_samples": 16,
    }
    body.update(overrides)
    status, resp = call(base, "POST", "/rounds", body)
    assert status == 200, f"开轮失败 {status}: {resp}"
    return resp


def submit(base: str, rid: str, sid: str, tokens: list[int]) -> dict:
    status, resp = call(base, "POST", f"/rounds/{rid}/samples",
                        {"sample_id": sid, "token_ids": tokens})
    assert status == 200, f"提交 {sid} 失败 {status}: {resp}"
    return resp


def raw_claim_socket(base: str, rid: str) -> socket.socket:
    """建立一条裸 TCP 领包连接并发出 GET，但不读取响应（模拟挂起的训练端）。"""
    parsed = urlparse(base)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    sock = socket.create_connection((host, port), timeout=10)
    sock.settimeout(10)
    request = (
        f"GET /rounds/{rid}/claim HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Accept: application/json\r\n"
        "Connection: keep-alive\r\n\r\n"
    )
    sock.sendall(request.encode("ascii"))
    return sock


# ---------------------------------------------------------------------------
# 场景 A：并发暂空，等待预算从各请求收到时算起（含排队）
# ---------------------------------------------------------------------------


def scenario_concurrent_empty(base: str, ts: int) -> None:
    title("场景 A：空轮 4 条 claim 同时到达 —— 只等一个窗口，waited_ms 含排队")
    rid = f"verify-conc-{ts}"
    wait = 0.8
    create_round(base, rid, claim_wait_seconds=wait, pack_len=16, min_tokens=8)

    results: list[dict] = []
    lock = threading.Lock()

    def worker(idx: int) -> None:
        t0 = time.monotonic()
        status, body = call(base, "GET", f"/rounds/{rid}/claim", timeout=15)
        elapsed = time.monotonic() - t0
        with lock:
            results.append({"idx": idx, "status": status, "body": body,
                            "elapsed": elapsed})

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    wall0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)
    wall = time.monotonic() - wall0

    results.sort(key=lambda r: r["idx"])
    print(f"  整批墙钟 wall={wall*1000:.0f}ms（窗口 W={wait*1000:.0f}ms；"
          f"修复前串行排队约 {4*wait*1000:.0f}ms）")
    for r in results:
        body = r["body"]
        print(f"  req{r['idx']}: client_elapsed={r['elapsed']*1000:7.1f}ms "
              f"HTTP {r['status']} status={body.get('status')} "
              f"waited_ms={body.get('waited_ms')}")

    check(len(results) == 4, "4 条并发请求全部返回")
    check(all(r["status"] == 200 and r["body"].get("status") == "empty"
              for r in results), "每条都得到 200 status=empty（暂空语义不变）")
    check(wall < wait + 1.2,
          f"整批墙钟 {wall:.2f}s ≈ 一个窗口（< {wait+1.2:.1f}s），后到请求未再等完整窗口")
    for r in results:
        waited = r["body"].get("waited_ms", -1) / 1000.0
        check(waited >= wait - 0.25,
              f"req{r['idx']} waited_ms={waited*1000:.0f}ms 覆盖自身完整预算（从收到请求算起）")
        check(abs(waited - r["elapsed"]) < 0.6,
              f"req{r['idx']} 回执耗时 waited_ms={waited*1000:.0f}ms "
              f"≈ 客户端实测 {r['elapsed']*1000:.0f}ms（排队时间已计入）")
        check(r["elapsed"] < wait + 1.0,
              f"req{r['idx']} 客户端耗时 {r['elapsed']:.2f}s 未超过 窗口+1s")

    status, info = call(base, "GET", f"/rounds/{rid}")
    check(status == 200 and info["package_count"] == 0
          and info["queued_samples"] == 0 and info["outstanding_package_no"] is None,
          "并发暂空后轮次仍无包、无未确认槽",
          detail=f"package_count={info.get('package_count')} "
                 f"queued={info.get('queued_samples')}")


# ---------------------------------------------------------------------------
# 场景 B：断开唯一领包连接 -> 断连后交样 -> 样本留队、无包
# ---------------------------------------------------------------------------


def scenario_disconnect_then_submit(base: str, ts: int) -> str:
    title("场景 B：断开唯一 claim 连接后再交样 —— 封包前撤销，样本留在队列")
    rid = f"verify-disc-{ts}"
    wait = 1.0
    create_round(base, rid, claim_wait_seconds=wait, pack_len=32, min_tokens=30)

    t_claim = time.monotonic()
    sock = raw_claim_socket(base, rid)
    print(f"  t=0.00s 已发出裸 claim 请求（连接保持挂起，不读响应）")

    time.sleep(0.35)
    t_close = time.monotonic()
    sock.close()  # 训练端断开唯一一条领包连接（发送 FIN）
    print(f"  t={t_close - t_claim:0.2f}s 客户端关闭连接（断连通知随后到达服务端）")

    # 给服务端轮询（50ms 切片）+ 撤销编排留出时间。
    time.sleep(0.4)

    # 领包等待期间/撤销之后，生产端照常交样：A(6)+B(24)=30 达到 min_tokens。
    submit(base, rid, "d-A", [1] * 6)
    print("  t=~0.75s 生产端提交 d-A（长度 6）")
    submit(base, rid, "d-B", [2] * 24)
    print("  t=~0.80s 生产端提交 d-B（长度 24）")

    # 越过“被撤销的那条旧 claim”的原始 deadline（t_claim + W）并留余量：
    # 若修复缺失，旧协程会在唤醒/到时限时把 A+B 封成 package #1。
    target = t_claim + wait + 0.8
    remaining = target - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)

    status, info = call(base, "GET", f"/rounds/{rid}")
    print(f"  越过旧 deadline 后 GET /rounds：HTTP {status}")
    print(f"  package_count={info['package_count']} queued_samples={info['queued_samples']} "
          f"queued_token_count={info['queued_token_count']} "
          f"outstanding={info['outstanding_package_no']} inflight={info['inflight_sample_count']}")
    check(status == 200, "轮次状态查询成功")
    check(info["package_count"] == 0,
          "断连的旧 claim 未在封包前/到时限时封包（package_count=0）")
    check(info["queued_samples"] == 2 and info["queued_token_count"] == 30,
          "晚到的 d-A/d-B 原样留在待领队列（2 条 / 30 token）")
    check(info["outstanding_package_no"] is None,
          "没有产生无人确认的 outstanding 包（样本名额未被死连接占用）")
    check(info["inflight_sample_count"] == 2,
          "未确认样本计数=队列 2 条（背压配额仍正确）")
    return rid


# ---------------------------------------------------------------------------
# 场景 C：在线新请求领包 -> 原包重领 -> ack 释放 -> 结束区分
# ---------------------------------------------------------------------------


def scenario_reclaim_ack(base: str, rid: str) -> None:
    title("场景 C：其他在线请求按原规则领包；未确认重领返回原包；ack 后释放名额")

    status, pkg = call(base, "GET", f"/rounds/{rid}/claim", timeout=15)
    print(f"  在线新 claim：HTTP {status} package_no={pkg.get('package_no')} "
          f"replayed={pkg.get('replayed')} samples={[s['sample_id'] for s in pkg.get('samples', [])]}")
    check(status == 200 and pkg.get("status") == "package", "在线请求成功领到包")
    check(pkg.get("package_no") == 1, "撤销后首次封包仍是 1 号包（没有遗留包号）")
    check([s["sample_id"] for s in pkg.get("samples", [])] == ["d-A", "d-B"],
          "队列中的断连后晚到样本按原规则整包入选（FIFO）")
    check(pkg.get("real_token_count") == 30 and pkg.get("padding_count") == 2,
          "组合 6+24=30，padding=2（pack_len=32）")
    original_tokens = pkg.get("token_ids")

    status, info = call(base, "GET", f"/rounds/{rid}")
    check(info["outstanding_package_no"] == 1 and info["inflight_sample_count"] == 2,
          "包未确认期间名额仍被占用（outstanding=1, inflight=2）")

    status, replay = call(base, "GET", f"/rounds/{rid}/claim", timeout=15)
    print(f"  再次 claim（重领）：HTTP {status} package_no={replay.get('package_no')} "
          f"replayed={replay.get('replayed')} reclaim_count={replay.get('reclaim_count')}")
    check(status == 200 and replay.get("replayed") is True, "重领标记 replayed=true")
    check(replay.get("package_no") == pkg.get("package_no"), "重领返回同一包号")
    check(replay.get("token_ids") == original_tokens
          and replay.get("causal_mask") == pkg.get("causal_mask"),
          "重领返回原包号与完整包体（token_ids/掩码完全一致）")
    check((replay.get("reclaim_count") or 0) >= 1, "reclaim_count 已递增")

    status, ack = call(base, "POST", f"/rounds/{rid}/packages/1/ack")
    print(f"  ack 包 1：HTTP {status} {json.dumps(ack, ensure_ascii=False)}")
    check(status == 200 and ack.get("advanced") is True and ack.get("duplicate") is False,
          "凭包号首次确认推进")
    check(ack.get("released_sample_count") == 2
          and ack.get("inflight_sample_count") == 0
          and ack.get("outstanding_package_no") is None,
          "确认后才释放 2 个样本名额，inflight 归零、outstanding 清空")

    status, dup = call(base, "POST", f"/rounds/{rid}/packages/1/ack")
    check(status == 200 and dup.get("duplicate") is True and dup.get("advanced") is False,
          "重复 ack 幂等不推进、不重复释放")

    # 空队列 + 进行中 -> 暂空（顺带复测修复后的空回执计时）
    t0 = time.monotonic()
    status, empty = call(base, "GET", f"/rounds/{rid}/claim", timeout=15)
    elapsed = time.monotonic() - t0
    print(f"  ack 后空轮 claim：HTTP {status} waited_ms={empty.get('waited_ms')} "
          f"实测 {elapsed:.2f}s status={empty.get('status')}")
    check(status == 200 and empty.get("status") == "empty", "空队列照旧返回 200 status=empty")
    check(empty.get("waited_ms", 0) >= 800, "暂空仍等满窗口（waited_ms≈1000）")

    status, _ = call(base, "POST", f"/rounds/{rid}/finish")
    check(status == 200, "生产端报送完成 finish")
    status, ended = call(base, "GET", f"/rounds/{rid}/claim")
    print(f"  finish 后 claim：HTTP {status} status={ended.get('status')} "
          f"package_count={ended.get('package_count')} acked_count={ended.get('acked_count')}")
    check(status == 410 and ended.get("status") == "ended",
          "已结束与暂空照旧区分：410 status=ended")
    check(ended.get("package_count") == 1 and ended.get("acked_count") == 1,
          "轮次收尾计数正确（1 包 / 1 已确认）")


# ---------------------------------------------------------------------------
# 可选：脚本自行拉起 uvicorn（与 Dockerfile CMD 一致）
# ---------------------------------------------------------------------------


def spawn_server(port: int) -> tuple[subprocess.Popen, str]:
    log_path = f"/tmp/pack-verify-{port}.log"
    log_f = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port), "--log-level", "info"],
        cwd=ROOT, stdout=log_f, stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            status, _ = call(base, "GET", "/healthz", timeout=2)
            if status == 200:
                return proc, log_path
        except Exception:
            pass
        if proc.poll() is not None:
            log_f.close()
            tail = open(log_path, errors="replace").read()[-3000:]
            raise RuntimeError(f"uvicorn 启动失败，日志尾部：\n{tail}")
        time.sleep(0.1)
    raise RuntimeError("uvicorn 健康检查超时")


def main() -> int:
    if len(sys.argv) > 1:
        base = sys.argv[1].rstrip("/")
        proc = None
        log_path = None
        print(f"目标服务（外部）：{base}")
    else:
        port = int(os.environ.get("PORT", "8090"))
        proc, log_path = spawn_server(port)
        base = f"http://127.0.0.1:{port}"
        print(f"已拉起本地 uvicorn：{base}（日志 {log_path}，Python {sys.executable}）")

    ts = int(time.time())
    try:
        status, health = call(base, "GET", "/healthz")
        if not (status == 200 and health.get("status") == "ok"):
            print(f"健康检查失败：HTTP {status} {health}")
            return 2
        print(f"健康检查通过：{health}")

        scenario_concurrent_empty(base, ts)
        rid = scenario_disconnect_then_submit(base, ts)
        scenario_reclaim_ack(base, rid)
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
            print(f"\n本地 uvicorn 已关停；服务日志：{log_path}")
            if FAILURES and log_path:
                print("---- 服务日志尾部（供排查） ----")
                try:
                    print(open(log_path, errors="replace").read()[-4000:])
                except OSError:
                    pass

    title(f"复测结果：{CHECKS - len(FAILURES)}/{CHECKS} 项通过")
    if FAILURES:
        print("RESULT: FAIL")
        for item in FAILURES:
            print(f"  - {item}")
        return 1
    print("RESULT: PASS —— 并发暂空计时、断连撤销后交样留队、原包重领/确认均符合预期。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
