# 交付自测报告（TEST_REPORT）

> **2026-12-03 第二轮修复**：已修复 `GET /rounds/{round_id}/claim` 的
> ①并发空轮计时起点（排队计入等待）与 ②封包前断连撤销两个缺陷，
> 新增 5 个回归用例（全套 **26 passed**）与 `scripts/verify_claim_fix.py`
> （真实 HTTP 三主线 **38/38**，含修复前基线 29/38 对照）。
> 完整修复内容、实测数据与待补事项见文末 **第 5–7 节**；以下第 1–4 节
> 为首轮交付的原始记录。

- 日期：2026-12-03（环境时间）
- 工作区：`/workspace`（git 仓库，分支 `main`，交付时工作区为新增文件，未提交 commit）
- 被测对象：FastAPI 打包 API（`app/`）+ 样例（`examples/`）+ 测试（`tests/`）

## 1. 测试环境

| 项 | 实际情况 |
| --- | --- |
| OS | Linux 7.0.0-31-generic（x86_64），非 root 用户 `node` |
| Python | 系统 `/usr/bin/python3` = 3.11.2（无 pip/ensurepip）；另用 uv 0.13.12 建虚拟环境 `/tmp/packvenv` |
| 关键依赖（实测安装并测试通过） | fastapi 0.115.6、uvicorn 0.34.0（standard extras）、pydantic 2.14.4、starlette 0.41.3、pytest 8.3.4、httpx 0.28.1 |
| Docker | 本沙箱**无 docker/podman 二进制、无 daemon、无 sudo**，因此未实际 `docker compose build/up`；`docker-compose.yml` 已用 PyYAML 做结构校验，启动命令与 Dockerfile CMD 一致并已用 uvicorn 实测 |
| 网络 | 可访问 PyPI（curl HEAD https://pypi.org/simple/ → HTTP/2 200） |

依赖版本已对齐写入 `requirements.txt`（fastapi==0.115.6 / uvicorn[standard]==0.34.0 / pydantic==2.14.4）。

## 2. 自动化测试

命令：

```bash
/tmp/packvenv/bin/python -m pytest tests/ -v
```

结果：**21 passed, 1 warning in ~2.5s**（warning 仅为 Starlette TestClient 内部
anyio 别名的 DeprecationWarning，与本项目代码无关）。

用例清单（全部 PASSED）：

```
tests/test_api.py::test_create_round_validation                                    PASSED
tests/test_api.py::test_round_not_found                                             PASSED
tests/test_api.py::test_happy_path_reclaim_ack_idempotent_empty_ended              PASSED
tests/test_api.py::test_ack_unknown_package_404                                     PASSED
tests/test_api.py::test_historical_duplicate_ack_must_not_clear_new_outstanding     PASSED
tests/test_api.py::test_duplicate_sample_id_rejected                                PASSED
tests/test_api.py::test_sample_longer_than_pack_rejected_but_boundary_accepted      PASSED
tests/test_api.py::test_unconfirmed_quota_rejects_and_ack_releases                  PASSED
tests/test_api.py::test_submit_after_finish_rejected                               PASSED
tests/test_api.py::test_finish_flushes_partial_package_below_min                    PASSED
tests/test_api.py::test_get_package_by_number                                      PASSED
tests/test_api.py::test_concurrent_claims_return_same_package                      PASSED
tests/test_api.py::test_late_arrival_sample_included_in_waiting_package            PASSED   ← 晚到
tests/test_api.py::test_late_sample_that_improves_fill_is_chosen_over_earlier_alternatives PASSED
tests/test_packing.py::test_select_forces_head_and_minimizes_padding               PASSED
tests/test_packing.py::test_select_beats_greedy_first_fit                          PASSED
tests/test_packing.py::test_select_head_fills_whole_pack                           PASSED
tests/test_packing.py::test_select_preserves_queue_order                           PASSED
tests/test_packing.py::test_build_single_sample_mask_positions_labels              PASSED
tests/test_packing.py::test_build_two_samples_are_block_causal_and_independent      PASSED
tests/test_packing.py::test_mask_is_symmetric_invariant_for_demo_check              PASSED
======================== 21 passed, 1 warning in 2.54s =========================
```

自测过程中发现并修复的真实缺陷：

1. 初版在 `asyncio.Condition.wait(timeout=...)` 上传了 `timeout` 关键字——
   asyncio 版 `Condition.wait()` 不支持超时参数（与 threading 版不同），
   导致所有需要等待的 claim 抛 `TypeError`（首轮 5 failed / 16 passed）。
   修复为 `await asyncio.wait_for(cond.wait(), timeout=remaining)` 并捕获
   `asyncio.TimeoutError` 回到主循环重选/判定 deadline；修复后 21/21 通过。
2. 重构 `Package` 响应字段时曾引用不存在的 `self._pack_len`（且
   `dict.get` 默认值会提前求值），改为显式 `pack_len/pad_token_id` 字段。

静态检查：`python -m compileall app examples tests scripts` 退出码 0。

## 3. 真实 HTTP 端到端实测

### 3.1 一键自测脚本

`PYTHON=/tmp/packvenv/bin/python PORT=8011 bash scripts/run_selftest.sh`
（脚本依次执行 pytest → 后台启动 uvicorn → 运行 `examples/demo_client.py`，
结束自动关停服务）。整脚本退出码 0，样例输出末尾：

```
============================================================================
样例运行结果
============================================================================
✅ 全部检查通过：晚到并入包、重领原包、幂等确认、配额拒收、
   最小填充组合、finish 即发、暂空/结束区分均符合预期。
==> 自测全部完成
```

### 3.2 晚到 + 重领关键实测输出（真实服务，端口 8011/8013 各跑过）

主轮次配置 `pack_len=24, min_tokens=18, claim_wait_seconds=3`：
先提交长度 6 的 `demo-001`、长度 8 的 `demo-002`（当前最优合计 14 < 18，
claim 进入等待）；客户端线程在 **0.8s** 后提交长度 10 的晚到样本
`demo-late`。服务端实际返回：

```
包号=1 package_id=demo-main-1796287878-p0001
入选样本顺序=['demo-001', 'demo-002', 'demo-late']
token_ids=[101..106, 201..208, 301..310]            # 24 个，无补齐
position_ids=[0..5, 0..7, 0..9]                      # 每样本内从 0 编号
labels=[102,103,104,105,106,-100, 202..208,-100, 302..310,-100]
loss_mask=[1,1,1,1,1,0, 1,1,1,1,1,1,1,0, 1,1,...,1,0]
填充位数 padding_count=0，等包耗时 wait_ms=801.0
```

打印的 24×24 掩码为三个对角块（`#` 可见、`.` 屏蔽），与块内因果约定一致。

随后实测：

```
✅ 未确认期间再次 claim -> replayed=True
✅ 重领返回同一包号 / 重领内容与原包完全一致
✅ 凭包号 1 首次确认推进，释放 3 个样本名额；确认后 inflight=0
✅ 重复确认返回 duplicate=True 且不推进、不重复释放
```

### 3.3 最小填充组合实测

队列含长度 5/9/7/4 四个样本，`pack_len=24`，队首 5 强制：

```
包 2 入选=['demo-010'(5), 'demo-011'(9), 'demo-012'(7)]，padding_count=3
（DP 在剩余容量 19 内选 9+7=16，合计 21；长度 4 的 demo-013 落选留队，
  GET /rounds 确认 queued_samples=1, queued_token_count=4）
```

### 3.4 送完即发 + 结束信号

finish 后队列剩 `demo-013(4)+demo-020(3)`，claim 立即返回包 3
（`padding_count=17`），ack 后：

```
GET /claim -> HTTP 410
{"status":"ended","code":"ROUND_ENDED","package_count":3,"acked_count":3}
```

独立空轮次（`claim_wait_seconds=0.6`）无样本领取：

```
GET /claim -> HTTP 200 {"status":"empty","code":"ROUND_TEMPORARILY_EMPTY",
                        "waited_ms":600.0,...}   # 实测 elapsed>=0.5s
POST /finish 后 GET /claim -> HTTP 410 status=ended
```

配额轮次（`max_unconfirmed_samples=1`）：第 2 条提交实测
`HTTP 409 error.code=unconfirmed_quota_exceeded`，ack 释放后第 2 条可提交。

### 3.5 curl 走查脚本

`BASE=http://127.0.0.1:8012 PY=/tmp/packvenv/bin/python bash examples/curl_walkthrough.sh`
→ `exit=0`（完整日志 `/tmp/curl-walk.log`）。关键行：

```
==> 3 领包（两条样本 6+8=14 < min_tokens=20，无晚到）
  -> 封包 wait_ms=3000.0 padding=18（到时限封包）
==> 4 重领：package_no= 1 replayed= True padding= 18 wait_ms= 3000.0
==> 5 ack：{"duplicate":false,"advanced":true,"released_sample_count":2,"inflight_sample_count":0}
==> 6 重复 ack：{"duplicate":true,"advanced":false,"released_sample_count":0,...}
==> 7 空领：HTTP 200 {"status":"empty",...,"waited_ms":3000.0,...}
==> 8 finish 后领：HTTP 410 {"status":"ended",...,"package_count":1,"acked_count":1}
```

### 3.6 /docs 与 OpenAPI

后台 uvicorn（与 Dockerfile CMD 相同的 `uvicorn app.main:app --host ... --port ...`）：

```
GET /healthz        -> 200 {"status":"ok"}
GET /docs            -> 200, <title>Token Packing API（微调短样本打包） - Swagger UI</title>
GET /openapi.json    -> 200, 16243 bytes；9 个路径、10 个 schema：
  GET  /healthz
  GET,POST /rounds
  GET  /rounds/{round_id}
  POST /rounds/{round_id}/finish
  POST /rounds/{round_id}/samples
  GET  /rounds/{round_id}/claim
  POST /rounds/{round_id}/packages/{package_no}/ack
  POST /rounds/{round_id}/ack
  GET  /rounds/{round_id}/packages/{package_no}
```

### 3.7 零依赖样例兼容性

用**系统 `/usr/bin/python3`（3.11.2，未安装任何第三方包）**运行
`examples/demo_client.py` 打 venv 中启动的服务：退出码 0，
日志中 63 个 `✅` 检查标记全部通过（样例仅用 urllib/json/threading 标准库）。

### 3.8 Compose 配置校验

```bash
python -c "import yaml; yaml.safe_load(open('docker-compose.yml'))"
# docker-compose.yml OK -> services: ['packing-api']
# 断言 ports == ['8000:8000'] 且含 healthcheck —— 通过
```

## 4. 未覆盖 / 未执行项（如实记录）

- 未在本沙箱执行 `docker compose up --build`：环境无 Docker daemon 且无 root
  安装能力；Dockerfile 与 compose 仅做了静态/结构校验，容器内构建与健康检查
  留待有 Docker 的环境执行（命令见 README 第 3 节）。
- 未做压测/大规模队列性能测试；DP 复杂度与优化方向见 README 第 9 节。
- 未提交 git commit（用户未要求）；所有交付物在工作区未跟踪/未提交状态。

---

# 第二轮：`GET /rounds/{round_id}/claim` 缺陷修复与复测（2026-12-03）

针对题目指出的两个 claim 缺陷完成修复，并按要求复测
**并发暂空、断连后交样、原包重领**三条主线。本轮环境与第 1 节相同：
用 uv 0.13.12 重建 `/tmp/packvenv`（Python 3.11.2），安装与首轮对齐的
fastapi 0.115.6 / uvicorn 0.34.0 / pydantic 2.14.4 / starlette 0.41.3 /
pytest 8.3.4 / httpx 0.28.1；PyPI 可达。

## 5. 缺陷根因与修复内容

### 5.1 缺陷一：并发空轮时后到请求“排完队又等一个完整窗口”

- **复现（修复前基线，W=0.8s，4 条并发 claim，真实 uvicorn）**：
  整批墙钟 `wall=3204ms`；四个客户端实测耗时依次为
  `802.4 / 2403.8 / 1602.1 / 3203.0 ms`，而每条回执的
  `waited_ms` 都只有 `~800ms`——服务端计时起点在 `claim_lock`
  排队**之后**。
- **根因**：旧 `RoundStore.claim` 在
  `async with round_obj.claim_lock` 拿到编排锁之后才执行
  `start_monotonic = loop.time()` 并计算 `deadline`。`claim_lock`
  串行覆盖整条等待循环，后到请求排队期间不计入预算，拿锁后重新获得
  完整 `claim_wait_seconds`；`ClaimTemporarilyEmpty.waited_ms` 与
  包 `wait_ms` 同样不含排队时间。
- **修复（`app/store.py`）**：
  - `claim()` 进入即 `received_at = loop.time()`（早于 `claim_lock`
    获取），`deadline = received_at + claim_wait_seconds` 为绝对时刻；
  - 暂空 `waited_ms`、封包 `wait_ms` 全部改为 `loop.time() - received_at`，
    排队耗时计入回执；
  - 锁内等待只消费 `deadline - now` 的剩余预算：先到者用满窗口返回
    `empty`，排队后到者拿锁时预算通常已耗尽，立即返回暂空。
  - 行为不变项：到期有待领样本仍按原封包条件（达标/满包/finish/到时限）
    封包；空队列照旧区分 `200 status=empty` 与 `410 status=ended`。

### 5.2 缺陷二：断开唯一领包连接后，晚到样本仍可能被封包

- **复现（修复前基线，真实 TCP）**：裸 socket 向空轮（W=1.0s，
  `min_tokens=30`，pack_len=32）发出 claim 后不读响应，0.35s 关闭
  连接；随后提交 `d-A`(6 token) 与 `d-B`(24 token)（合计 30 达标）；
  越过旧 claim 原始 deadline 后 `GET /rounds` 实测：
  `package_count=1 queued_samples=0 queued_token_count=0
  outstanding_package_no=1 inflight_sample_count=2`。
  旧服务端协程对客户端断连**无任何感知**，被样本 `notify_all` 唤醒或
  到时限后照常选样、删队列、封 1 号包并置 `outstanding`，响应写向
  已关闭连接；该包无人 ack，样本名额被死连接长期占用。首轮 README
  第 7 节“客户端断开会取消正在等待的 claim”的描述在代码中并无实现。
- **修复（`app/store.py` + `app/main.py`）**：
  - `claim(..., is_disconnected=None)` 接收断连探测回调；HTTP 层
    （`app/main.py` 的 `claim_package(round_id, request: Request)`）
    注入 `request.is_disconnected`，存储层不依赖 Web 框架；
  - 新增 `_wait_cond_or_disconnect()`：Condition 等待按
    `DISCONNECT_POLL_INTERVAL=0.05s` 切片，每片先做一次非阻塞断连
    复查（实测空闲 peek 约 0.04ms，FIN 后约 10–50ms 可检出）；
  - 循环顶与**封包提交点前**各做一次断连复查；探测到断连即抛新异常
    `ClaimClientDisconnected`，异常传播时 `async with cond/claim_lock`
    正常释放 `round.lock` 与 `claim_lock`——不删队列、不建包、不置
    outstanding，其他在线请求可立即领包；
  - `main.py` 增加 `ClaimClientDisconnected` 处理器，映射
    `HTTP 499 {"status":"cancelled",
    "code":"CLAIM_CANCELLED_CLIENT_DISCONNECTED",...}`，并在
    `/docs` 的 claim 响应文档中登记 499；真实死连接上该响应不可达，
    服务日志无 traceback；
  - **提交点语义**：封包前最后复查之后的“移除入选样本→
    `build_package`→写 `packages/outstanding`→返回”是无 await 的
    同步段；一旦提交，包即为已封好的未确认包，之后断连不影响它——
    重领仍返回原包号与包体（`replayed=true`），只有 ack 才释放样本
    名额（既有逻辑与测试保持不变）。
  - 探测回调抛错时按“未断连”处理，不阻断正常领包。

### 5.3 新增/更新的交付物

| 文件 | 变更 |
| --- | --- |
| `app/store.py` | 计时起点前移至 `claim` 入口；新增 `ClaimClientDisconnected`、`DisconnectProbe`、`_probe_disconnected`、`_wait_cond_or_disconnect`；循环顶/封包前断连复查 |
| `app/main.py` | claim 路由注入 `Request` 并传 `request.is_disconnected`；新增 499 异常处理与 OpenAPI 499 响应；`/docs` 服务描述补充计时与断连语义 |
| `tests/test_claim_fixes.py` | **新增 5 个回归用例**（见 6.1） |
| `scripts/verify_claim_fix.py` | **新增**零依赖真实 HTTP 复测脚本：并发暂空（4 线程）、裸 TCP 断连后交样、在线领包/原包重领/ack/结束区分，共 38 项断言；可自带 uvicorn 或打 `BASE_URL` |
| `scripts/run_selftest.sh` | 由 3 步扩为 4 步，新增 `[4/4] verify_claim_fix.py "$BASE"` |
| `README.md` / `TEST_REPORT.md` | 同步计时口径、断连语义、用例数与本轮实测证据 |

## 6. 复测结果

### 6.1 自动化测试：26 passed（新增 5 个回归）

命令：`/tmp/packvenv/bin/python -m pytest tests/ -v`

```
tests/test_api.py（14 个，首轮既有，全部仍 PASSED）
tests/test_packing.py（7 个，全部仍 PASSED）
tests/test_claim_fixes.py::test_concurrent_empty_claims_budget_includes_queue            PASSED
tests/test_claim_fixes.py::test_disconnected_while_waiting_revokes_claim_and_later_claim_wins PASSED
tests/test_claim_fixes.py::test_disconnect_at_pre_seal_checkpoint_revokes_without_package PASSED
tests/test_claim_fixes.py::test_probe_error_does_not_block_claim                          PASSED
tests/test_claim_fixes.py::test_live_disconnect_then_submit_reclaim_and_ack              PASSED
======================== 26 passed, 3 warnings in 4.84s ========================
```

稳定性：全量连跑 3 轮均 `26 passed`；两个计时/真实断连敏感用例单独
连跑 5 轮均通过（每轮约 2.5s）。`python -m compileall app tests scripts
examples` 退出码 0。新增用例不依赖 pytest-asyncio（沿用仓库
`asyncio.run` 风格）；其中 `test_live_...` 在守护线程内启动真实
uvicorn（端口自取），用裸 socket 发 claim 并 `close()` 制造真实 FIN，
再用 httpx 同步客户端完成交样/查询/领包/重领/ack/finish 闭环。

### 6.2 修复前基线对照（同一脚本、同一场景）

将 `git archive HEAD`（修复前原始交付）解到 `/tmp/oldcode`，用同一
venv 启动旧 uvicorn（127.0.0.1:8091），运行
`scripts/verify_claim_fix.py http://127.0.0.1:8091`：**退出码 1，
29/38 项通过**，9 项失败正好对应两个缺陷：

```
场景 A（W=0.8s，4 并发空轮）：整批墙钟 wall=3204ms（新代码 ~0.81s）
  req0 client_elapsed=802.4ms  waited_ms=800.0
  req1 client_elapsed=2403.8ms waited_ms=801.0   ← 排队后又等完整窗口
  req2 client_elapsed=1602.1ms waited_ms=801.0
  req3 client_elapsed=3203.0ms waited_ms=800.0   ← 最严重
  [FAIL] 整批墙钟 3.20s ≈ 一个窗口
  [FAIL] req1/req2/req3 回执 waited_ms ≈ 客户端实测（排队未计入）
场景 B（断连后交样）：package_count=1 queued_samples=0 outstanding=1 inflight=2
  [FAIL] 断连的旧 claim 未撤销封包 / 样本未留队 / 产生无人确认 outstanding
```

旧代码场景 C 中在线新 claim 拿到的是死连接旧协程封好的 1 号包
（`replayed=True, reclaim_count=2`）——这恰好印证“封包即提交、重领
返回原包”的既有机制本身正确，问题只在封包前缺少断连撤销。

### 6.3 修复后真实 HTTP 复测：38/38 通过（三次运行）

1. 脚本自带 uvicorn（127.0.0.1:8090，日志 `/tmp/pack-verify-8090.log`）：
   **38/38 PASS，退出 0**；服务日志无 Traceback/ERROR。
2. 一键自测 `PYTHON=/tmp/packvenv/bin/python PORT=8010
   bash scripts/run_selftest.sh`（日志 `/tmp/selftest-full.log`）：
   **退出 0** —— pytest `26 passed`；`examples/demo_client.py`
   **63 个 ✅ 全过**（晚到包 `wait_ms=801.0, padding_count=0`）；
   修复复测 **38/38 PASS**。
3. 以 Dockerfile 完全相同的启动命令
   `uvicorn app.main:app --host 0.0.0.0 --port 8000` 起服务
   （PID 674，日志 `/tmp/pack-docs-8000-final.log`），对
   `http://127.0.0.1:8000` 再跑复测（`/tmp/verify-port8000-final.log`）：
   **38/38 PASS，退出 0**。

修复后关键实测值（端口 8000 末次运行；8090/8010 结果同量级）：

```
场景 A：整批墙钟 wall=812ms（W=800ms；修复前 3204ms）
  req0 client_elapsed=802.5ms waited_ms=801.0
  req1 client_elapsed=811.3ms waited_ms=801.0   # 含 ~0.8s 排队
  req2 client_elapsed=811.7ms waited_ms=802.0
  req3 client_elapsed=810.6ms waited_ms=802.0
  轮次状态：package_count=0 queued_samples=0 outstanding=None
场景 B：t=0.35s 关连接 → ~0.75/0.80s 交 d-A(6)/d-B(24)
  越过旧 deadline 后：package_count=0 queued_samples=2
                     queued_token_count=30 outstanding=None inflight=2
场景 C：在线 claim → package_no=1 replayed=False samples=['d-A','d-B']
        重领     → package_no=1 replayed=True reclaim_count=1
                   token_ids/causal_mask 与原包完全一致
        ack 1    → advanced=true released_sample_count=2 inflight=0 outstanding=None
        重复 ack → duplicate=true advanced=false released=0
        ack 后空领 → HTTP 200 status=empty waited_ms=1001.0
        finish 后领 → HTTP 410 status=ended package_count=1 acked_count=1
```

另用 ASGI 直连 + monkeypatch `Request.is_disconnected→True` 验证
499 处理器：`GET /claim` 返回 `499 {"status":"cancelled",
"code":"CLAIM_CANCELLED_CLIENT_DISCONNECTED",...}`，轮次状态仍为
无包、空队列（脚本 `/tmp/probe/check_499.py`）。

### 6.4 /docs 演示与 Compose 校验

- 端口 8000 服务（Dockerfile 同款命令）实测：
  `GET /healthz` → 200 `{"status":"ok"}`；`GET /` → 307 跳转
  `/docs`；`GET /docs` → 200 且
  `<title>Token Packing API（微调短样本打包） - Swagger UI</title>`；
  `GET /openapi.json` → 9 个路径、10 个 schema；
  `/rounds/{round_id}/claim` 的 GET 参数仅 `round_id`（未泄漏 Request），
  响应键为 `200/404/410/422/499`；`info.description` 已含计时起点与
  断连撤销说明。
- `examples/curl_walkthrough.sh` 对 `http://127.0.0.1:8000` 运行
  （日志 `/tmp/curl-walk-8000.log`）：**exit 0**；3s 窗口到时限封包
  `wait_ms=3000.0 padding=18`；重领 `package_no=1 replayed=True`；
  首次 ack `advanced=true released_sample_count=2`；重复 ack
  `duplicate=true`；空领 `HTTP 200`；finish 后 `HTTP 410`。
- Compose：下载独立 Docker Compose v2.32.4
  （`/tmp/tools/docker-compose`）执行
  `docker-compose -f /workspace/docker-compose.yml config` → **rc=0**，
  正确渲染 `packing-api` 服务、`8000:8000` 端口映射与 healthcheck；
  执行 `up --build -d` 实测失败：
  `unable to get image 'token-packing-api:1.0.0': Cannot connect to the
  Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?`
  沙箱内无 docker/podman/nerdctl 等运行时、无 `/var/run/docker.sock`、
  `/proc/self/status` CapEff=0 且无 sudo，故无法实际 `docker compose up`；
  已用容器内同一启动命令在 0.0.0.0:8000 完成等价演示与复测。

## 7. 本轮待补事项 / 如实说明

1. **Docker Compose 实跑仍待有 Docker 的环境**：本沙箱无 daemon/权限，
   仅完成 Compose v2.32.4 配置校验与 `up` 失败取证；镜像构建（含本次
   `app/` 改动，`COPY app ./app` 会使层缓存失效）、容器 healthcheck 与
   浏览器 `/docs` 需在 Docker 主机执行 `docker compose up --build` 确认。
2. **断连检测粒度**：当前为 50ms 轮询 peek，断连撤销延迟上界约一个
   轮询间隔+调度；如训练端要求毫秒级感知，可改为在 HTTP 层起 watcher
   直接消费 ASGI `http.disconnect` 并以 `asyncio.Event` 与 Condition
   等待竞速。
3. **封包提交点竞态为刻意语义**：最后一次断连复查与同步封包提交之间
   无 await；若 FIN 在该同步段内被内核/ASGI 投递，包按“已封好”保留，
   走重领/ack 闭环——与题目“已经封好的未确认包，重领仍返回原包号和
   包体，确认后才释放样本名额”一致。
4. **499 响应不可达性**：真实断开的连接上 499 响应无法送达客户端，
   该状态码主要服务 ASGI/测试与语义记录；判定修复是否生效以服务端
   状态（未封包、样本留队、锁释放）为准，本轮已用裸 TCP 与存储层
   探测两类测试覆盖。
5. 首轮列示的既有限制不变：纯内存单进程、DP 选包复杂度、
   `min_tokens` 可大于 `pack_len` 的宽松行为、无鉴权/指标/轮次 TTL、
   稠密掩码格式等（见 README 第 9 节）。
6. 未执行 git commit（用户未要求）；全部修复在工作区文件中。另注：
   本仓库索引保留了初始 archive 提交后对跟踪文件的暂存删除状态，
   `app/`、`tests/`、`scripts/` 等以未跟踪新文件形式存在；如需提交
   可按要求 `git add` 后创建带规定 attribution 的 commit。
