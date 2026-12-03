# 库房打印终端 · 入库标签模板网关（FastAPI + Docker Compose）

库房打印终端经网关下载入库标签模板。同一个模板地址
`GET /api/templates/inbound-label` 起初对应**公版**模板；在 `/docs` 或中文控制台
一键换版后，源站按 `Accept-Language` 返回**中文 / 英文**分版。网关严格遵守源站的
`Vary: Accept-Language` 与 `Cache-Control: max-age`，过期用 `ETag` 复验，
同一语言的并发复验在网关内**单飞**（源站只收到一次请求），并通过**缓存代次**
保证两条竞态不变量：

1. 收到 304 时，只续用**发起复验那一刻选中的正文**；
2. 换版后迟到的复验答复（无论 304 还是 200）都**不能回写缓存**，
   另一种语言的请求也绝不会共用其它语言的模板正文。

**本次交付修复了 `/api/admin/switch-mode` 本身的换版交错缺陷**：两笔换版并发时
回执不再串带另一笔的配置；模式 / 模板版本 / max-age 作为**一笔原子配置**一起生效，
未填项沿用生效前的值，回执返回**该笔**生效时的配置；源站明确拒绝换版时网关不推进
配置、不失效缓存，终端仍按最近一次成功配置取模板；换版不等待慢下载，切换中的下载
只可能拿到完整旧配置或完整新配置，成功回执之后发起的下载一律按最新生效配置处理。
修复后自测从 74 项增至 **144 项断言（11 组）全部通过**，含新增 C1–C4 换版交错 /
慢下载跨越 / 源站拒绝场景。

---

## 1. 架构与数据流

```
库房打印终端 / 浏览器 / 自测脚本
        │  GET /api/templates/inbound-label
        │  Accept-Language: zh-CN | en-US | (空)
        ▼
┌──────────────────────────────────────────────┐
│  gateway  (FastAPI, 单 worker, :8000)         │
│  ┌──────────────────────────────────────────┐ │
│  │ SwitchManager（switch_state.py）           │ │
│  │  asyncio.Lock 串行化每笔换版               │ │
│  │  合并缺省项(沿用生效前值) → 原子下发       │ │
│  │  → 成功才提交 EffectiveConfig(rev)         │ │
│  │  → cache.invalidate_all() 代次失效         │ │
│  │  拒绝(409/4xx/5xx)：不提交、不失效         │ │
│  └───────────────┬──────────────────────────┘ │
│  CacheStore（按语言桶 zh/en/default 分键）      │
│  fresh HIT / stale ETag 复验 / 单飞 Future     │
│  304 正文快照 + generation 代次提交校验         │
│                  │ httpx (AsyncClient)         │
└──────────────────┼────────────────────────────┘
                   │  GET  /templates/inbound-label
                   │  Accept-Language + If-None-Match
                   │  POST /admin/switch（原子换版，本次新增）
                   ▼
┌──────────────────────────────────────────────┐
│  origin  样例源站 (FastAPI, :8001)            │
│  · 内容协商：public 全返公版；i18n zh/en 分版  │
│  · 每版稳定 ETag ("pub-1"/"zh-2" …)           │
│  · Vary: Accept-Language；max-age=<可配>       │
│  · 304 条件复验；慢延迟 + 确定性闸门(gate)     │
│  · ★ POST /admin/switch：模式+max-age+版本     │
│    在同一无 await 同步临界区原子落盘           │
│  · ★ /admin/switch/reject-arm|release：       │
│    显式拒绝故障注入（武装后 /admin/switch 409）│
│  · /admin/* 换版、发版、慢回包、请求日志       │
└──────────────────────────────────────────────┘
```

两个服务都是 FastAPI；`docker-compose.yml` 编排 `origin`、`gateway` 两个常驻服务，
以及 `test` profile 下的一次性 `selftest` 容器（运行 144 项端到端断言）。

### 1.1 缓存层既有竞态是怎么被封死的

缓存条目 `Entry` 以**语言归一化桶**为键（`gateway/app/lang.py` 与
`origin/app/negotiation.py` 同一份契约：`zh* → zh`、`en* → en`、其余/缺省 →
`default`）。核心逻辑在 `gateway/app/cache.py`：

- **分语言隔离**：缓存键含语言桶，`zh` 条目永远不会被 `en` 请求读到；
  网关响应带 `Vary: Accept-Language`、`X-Cache-Key`、`X-Config-Rev` 便于核对。
- **同语言单飞**：条目过期后第一个请求成为 leader，把 `asyncio.Future` 挂到
  `entry.inflight`；同键并发请求直接 `await` 同一个 Future（计数
  `joined_singleflight`、快照 `waiters` 可观测）。leader 回源只发一次带
  `If-None-Match` 的复验请求。
- **304 只用发起时正文**：进入复验立即快照 `selected_body / selected_etag`；
  收到 304 后只把快照续期写回，不重读可能已被换版改动/摘除的条目。
- **代次防迟到回灌**：每次换版/清缓存对条目 `generation += 1` 并摘除
  （`CacheStore.clear / invalidate_all`）。复验返回时若代次不符，提交一律丢弃并计入
  `commit_rejected_generation`，响应头给出
  `..._GENERATION_REJECTED` 与 `X-Cache-Commit: rejected`。发起方仍拿到它该得的
  响应（304 是发起时旧正文，200 是源站刚返回的新正文），缓存不留迟到内容。

> 单飞与换版串行化的范围都是**单个网关进程的事件循环**，所以 Compose 中网关固定
> `--workers 1`（Dockerfile 内有注释）。多副本扩展方案见第 7 节未完成项。

### 1.2 本次新增：换版三元组原子生效与回执隔离

修复前的 `POST /api/admin/switch-mode` 把一笔换版拆成**多次串行 HTTP 调用**
（`/admin/mode` → `/admin/config` → 若干 `/admin/publish` → `GET /admin/state`），
最后才 `cache.invalidate_all()`。这带来两个已实测复现的缺陷（证据见 5.2）：

- **回执串配置**：两笔换版交错时，每笔回执末尾都重新 `GET /admin/state` 回读**全局
  最终态**，于是 A 笔的回执可能带上 B 笔（或两笔写了一半）的 mode/版本/max-age；
  12 轮并发探针 **12/12** 出现串带。
- **混合配置窗口**：源站在多次调用之间处于“半换版”状态。例如
  `{mode:"i18n", zh_version:2, max_age:30}` 按旧顺序先改 max-age、后发 zh v2，
  高速轮询源站状态可观测到混合元组 `(i18n, max_age=30, zh=1)`——即**新 max-age 配
  旧中文模板**；缓存未命中的 zh 终端若在该窗口回源，就会拿到旧 ZH-v1 正文并按新
  max-age 缓存/下发。18 秒压力探针（748 个 zh 请求 + 交替换版）在基线观测到
  `('i18n',10,2)` 与 `('i18n',30,1)` 两种混合元组；修复后为 `[]`。

修复后的机制（`gateway/app/switch_state.py` + `origin/app/main.py`）：

1. **源站原子落盘**：新增 `POST /admin/switch`，接收完整
   `{mode, max_age, versions:{public,zh,en}}`，在一个**没有任何 `await` 的同步
   临界区**里完成全部赋值；模板请求的状态读取也在同一事件循环上，不可能插进赋值
   中间。响应回传应用后的完整 `state` 与 `applied` 快照、换版序号 `seq`、历史记录。
2. **网关串行 + 合并**：`SwitchManager` 用一把 `asyncio.Lock` 把
   “读源站当前 state 作合并基线 → 缺省字段沿用生效前值 → 调原子 `/admin/switch`
   → 提交 `EffectiveConfig(rev)` → `cache.invalidate_all()`”包成不可穿插的临界区。
   `mode` 也改为可缺省（不传则保持当前模式）。合并基线每次先读源站 `/admin/state`
   的真实值，因此经 `/api/admin/publish`、`/api/admin/origin/config` 或直接操作
   源站造成的版本/max-age 变更也不会被后续换版的缺省合并回退。
3. **回执专属快照**：成功回执的 `effective_config`（及别名 `config`）就是**本笔**
   合并并被源站接受的那份配置（含单调 `rev`），不再事后回读全局状态；同时保留
   旧字段 `ok / mode / cache_entries_removed / origin_state / cache` 以兼容既有
   调用与 74 项老断言。
4. **拒绝不推进**：源站返回 `status>=400` 或 `ok=false`（故障开关武装时为 409；
   参数非法为 422；5xx/网络错误同理）时，网关不提交新配置、**不调用缓存失效**，
   回执 HTTP 409，体里同时给出 `attempted_config`（本笔想生效的合并配置）与
   `effective_config / last_success_config`（仍是最近一次成功配置）。终端继续命中
   旧缓存；即使清空网关缓存后重新 MISS 回源，源站状态也从未被拒绝的换版改动。
5. **换版不等慢下载**：换版临界区只 await 管理调用；模板读路径（含慢延迟、闸门、
   单飞 Future）**从不获取**该锁，缓存失效也是同步代次操作、不等待在途下载。
   实测 2.5s 慢下载在途时换版接口 **9ms** 返回。
6. **切换中的下载语义**：闸门/慢延迟都发生在源站“读取当前配置并协商”**之前**，
   所以在途请求释放后读到的必然是原子换版后的某个完整状态——要么是换版前已选中的
   完整旧配置（304 续用快照，代次拒绝回写但调用方拿到旧正文），要么是换版后的完整
   新配置（200 新正文，迟到提交同样被代次拦截）。成功回执之后发起的下载面对已清空
   的缓存与最新 `EffectiveConfig`，MISS 回源拿到完整新配置并按响应里的新 max-age
   一起入缓存（C2 断言 ZH-v1+max30、ZH-v2+max40 等配对）。

> 控制台 `GET /`（`gateway/app/console.html`，零外部依赖）已同步增加 max-age
> 输入、换版拒绝武装/解除按钮与“当前生效 rev/mode/max-age/versions”实时行；
> `/docs` Swagger 自动暴露全部新接口。

---

## 2. 目录结构

```
/workspace
├── docker-compose.yml            # 编排 origin / gateway / selftest(profile=test)（本次无需改动）
├── .gitignore
├── README.md                     # 本文档（实现 + 修复说明 + 实测结果 + 未完成项）
├── origin/                       # 本地 HTTP 样例源站（FastAPI）
│   ├── Dockerfile  requirements.txt  .dockerignore
│   └── app/
│       ├── main.py               # 协商/ETag/304/max-age、★原子 /admin/switch、★拒绝故障注入、闸门、日志、reset
│       └── negotiation.py        # Accept-Language 归一化契约
├── gateway/                      # 标签模板下载网关（FastAPI）
│   ├── Dockerfile                # 单 worker（单飞/换版串行前提）
│   ├── requirements.txt          # fastapi / uvicorn / httpx（钉版）
│   ├── .dockerignore
│   └── app/
│       ├── main.py               # 模板接口 + 全部 /api/admin/*（含重写后的 switch-mode）+ / 控制台
│       ├── switch_state.py       # ★ 新增：EffectiveConfig + SwitchManager（串行/合并/回执/拒绝语义）
│       ├── cache.py             # 分桶缓存 / 单飞 / 304 快照 / generation 代次
│       ├── lang.py               # 语言桶归一化
│       ├── origin_client.py      # httpx 异步源站客户端
│       ├── config.py             # 环境变量配置
│       └── console.html          # 零依赖中文运维控制台（已加 max-age/拒绝注入/生效配置）
└── tests/
    ├── Dockerfile                # selftest 镜像（仅标准库脚本，COPY concurrency_check.py）
    ├── concurrency_check.py       # ★ 144 项端到端断言：DOCS + S0–S5(74) + C1–C4(70)
    ├── run_local.sh             # 无 Docker 时一键起服务+跑自测并落盘结果
    ├── .dockerignore
    └── results/
        ├── self-test-output.txt          # 正式复现：run_local.sh 全新进程链路 144/144
        ├── repeat-run-1.txt              # 稳定性复跑 1：144/144
        ├── repeat-run-2.txt              # 稳定性复跑 2：144/144
        ├── switch-fix-before-receipts.txt  # 修复前探针：并发回执 12/12 串配置
        ├── switch-fix-after-receipts.txt   # 修复后探针：0/12 串配置
        ├── switch-fix-before-mixed-config.txt # 修复前混合配置元组证据
        └── switch-fix-after-mixed-config.txt   # 修复后混合元组为空
```

---

## 3. 启动方式

### 3.1 推荐：Docker Compose（目标环境）

```bash
# 在仓库根目录
docker compose up --build          # 前台启动；或  docker compose up -d --build
```

启动后：

| 地址 | 用途 |
|---|---|
| http://localhost:8000/docs | 网关 Swagger UI：取模板、换版（含 max-age/版本）、拒绝注入、慢回包全部可 Try it out |
| http://localhost:8000/ | 零依赖中文运维控制台（新增 max-age、换版拒绝开关、当前生效配置行） |
| http://localhost:8000/openapi.json | OpenAPI 描述（当前 **19** 个路径） |
| http://localhost:8001/docs | 样例源站自己的 Swagger（观测协商/ETag/原子换版/闸门） |
| http://localhost:8001/admin/state | 源站模式、版本、max-age、闸门、换版拒绝开关与换版历史 |

停止：`docker compose down`。

运行内置并发自测（一次性容器，结果直接打印；脚本现为 144 项断言，含本次 C1–C4）：

```bash
docker compose --profile test run --rm selftest
# 期望末行：SELF-TEST RESULT: 144 passed / 0 failed / 144 checks / ALL CHECKS PASSED ✅
```

> 本沙箱没有 Docker 运行时（无 `docker`/`docker compose` 二进制、无
> `/var/run/docker.sock`、无 sudo/root），因此 Compose 构建未在本机实际执行；
> 等价验证见 5.3 与第 7 节说明。

### 3.2 本机无 Docker 复现（本沙箱就是这样验证的）

需要 Python 3.11+ 与 `fastapi==0.115.6 uvicorn[standard]==0.34.0 httpx==0.28.1`
（与两份 `requirements.txt` 钉版一致）。标准做法：

```bash
python3 -m venv /tmp/label-venv && /tmp/label-venv/bin/pip install -r gateway/requirements.txt
PYTHON=/tmp/label-venv/bin/python bash tests/run_local.sh
# 脚本启动 :8001 origin 与 :8000 gateway（命令与 Dockerfile CMD 完全一致）、
# 等待健康检查、运行 144 项自测，输出写入 tests/results/self-test-output.txt，退出码即结果。
```

本沙箱系统 Python 无 pip/venv 模块，实际用引导的 pip 把依赖装到
`/tmp/label-pylibs`，并以包装器注入 `PYTHONPATH` 后执行同一脚本（见 5.3）。
也可手动起两个进程后直接 `python3 tests/concurrency_check.py`
（地址可用 `GATEWAY_BASE_URL` / `ORIGIN_BASE_URL` 覆盖；自测脚本仅用标准库）。

---

## 4. 在 /docs 上的操作脚本（等价 curl）

**① 取模板**——`GET /api/templates/inbound-label`，`Accept-Language` 填
`zh-CN` / `en-US` / 留空：

```bash
curl -i http://localhost:8000/api/templates/inbound-label -H 'Accept-Language: zh-CN'
# 关键响应头：
#   X-Cache: MISS | HIT | REVALIDATED_304 | REVALIDATED_200 | *_GENERATION_REJECTED | STALE_FALLBACK
#   X-Cache-Commit: committed | rejected | none
#   X-Cache-Key: zh | en | default      X-Config-Rev: <当前换版 rev>
#   ETag: "zh-1"     Vary: Accept-Language
#   Cache-Control: public, max-age=<剩余秒数>
```

**② 换版（本次修复的接口）**——`POST /api/admin/switch-mode`：

```bash
# 初始公版（任何语言都返回 PUBLIC-TEMPLATE-v1）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"public"}'

# 换成中英文分版；未填的 public/zh/en 版本与 max-age 沿用生效前值
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"mode":"i18n"}'

# 一笔换版同时给模式 + 中文版本 + max-age（public/en 版本缺省沿用）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' \
     -d '{"mode":"i18n","zh_version":2,"max_age":30}'

# 只调 max-age（mode 与全部版本都缺省，全部沿用）
curl -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' -d '{"max_age":42}'
```

成功回执（本笔专属配置快照，节选自 5.3 的真实冒烟）：

```json
{
  "ok": true, "action": "switch-mode", "rejected": false, "rev": 3,
  "mode": "i18n",
  "requested": {"mode": "i18n", "max_age": 30, "zh_version": 2},
  "effective_config": {
    "rev": 3, "mode": "i18n", "max_age": 30,
    "versions": {"public": 1, "zh": 2, "en": 1},
    "source": "switch-mode"
  },
  "cache_entries_removed": 0,
  "origin_state": {"mode": "i18n", "max_age": 30,
                   "versions": {"public": 1, "zh": 2, "en": 1}},
  "origin_switch": {"seq": 1, "applied": {"mode": "i18n", "max_age": 30,
                   "versions": {"public": 1, "zh": 2, "en": 1}}}
}
```

> 并发两笔时，两笔回执各自的 `effective_config` 都等于**本笔**合并结果；
> 网关串行化后 `GET /api/admin/switch-state` 与源站 `/admin/state` 都等于最后
> 获得锁的那一笔完整配置，绝不会出现跨笔混合元组（C1 三轮 × 双笔并发断言）。

查看网关当前生效配置与最近 20 条换版事件：

```bash
curl http://localhost:8000/api/admin/switch-state
```

**③ 源站明确拒绝换版（演练“拒绝后仍按最近成功配置取模板”）**：

```bash
# 武装拒绝开关：此后源站 POST /admin/switch 一律 409 且不改任何状态
curl -X POST http://localhost:8000/api/admin/origin/switch-reject/arm
# 尝试一笔会改变配置的换版 -> 网关返回 HTTP 409，体中 effective_config 仍是上一成功配置
curl -s -w '\nHTTP %{http_code}\n' -X POST http://localhost:8000/api/admin/switch-mode \
     -H 'Content-Type: application/json' \
     -d '{"mode":"public","public_version":1,"zh_version":1,"en_version":1,"max_age":1}'
# 此时取模板（无论 HIT 还是先清缓存再 MISS）都仍是拒绝前最近一次成功配置
curl -H 'Accept-Language: zh-CN' http://localhost:8000/api/templates/inbound-label
# 解除开关后换版恢复正常
curl -X POST http://localhost:8000/api/admin/origin/switch-reject/release
```

拒绝回执（真实冒烟，G = i18n / zh-v2 / max30）：

```json
{
  "ok": false, "rejected": true, "error": "origin_switch_rejected", "origin_status": 409,
  "attempted_config": {"rev": 4, "mode": "public", "max_age": 1,
                       "versions": {"public": 1, "zh": 2, "en": 1}},
  "effective_config": {"rev": 3, "mode": "i18n", "max_age": 30,
                      "versions": {"public": 1, "zh": 2, "en": 1}}
}
```

**④ 模拟慢回包与确定性闸门**：

```bash
curl -X POST http://localhost:8000/api/admin/origin/slow \
     -H 'Content-Type: application/json' -d '{"delay_ms":1500}'  # 或 0 关闭
curl -X POST http://localhost:8000/api/admin/origin/gate/arm    # 模板请求在源站挂起
# ... 此时发并发下载 / 换版（换版不被闸门阻塞）...
curl -X POST http://localhost:8000/api/admin/origin/gate/release
```

观测与重置：

```bash
curl http://localhost:8000/api/admin/cache            # 条目/状态/代次/metrics
curl http://localhost:8000/api/admin/origin/requests  # 源站请求日志(seq/桶/INM/304|200/pending)
curl -X POST http://localhost:8000/api/admin/cache/expire -H 'Content-Type: application/json' -d '{"key":"zh"}'
curl -X POST http://localhost:8000/api/admin/reset   # 源站回公版 v1/max-age 默认、解除闸门与拒绝开关、清缓存与生效配置
```

---

## 5. 自测方案与实测结果

### 5.1 自测如何做到确定性、覆盖哪些需求

`tests/concurrency_check.py` 纯标准库、黑盒 HTTP，共 **144 条断言、11 个场景组**。
并发时序不靠 sleep 猜：用源站**闸门**同步——武装闸门 → 屏障同时发起 N 个请求 →
轮询 `/admin/requests` 直到源站出现 `pending` 记录（单飞 leader 已挂闸门）→
断言源站请求数/INM/waiters → 在挂起期间执行换版 → 释放 → 收集响应并核对缓存快照
与计数。每个场景开头 `POST /api/admin/reset`，可重复执行。

| 组别 | 断言数 | 覆盖的需求点 |
|---|---:|---|
| DOCS | 4 | `/docs` 200、OpenAPI 16 个关键路径齐全（含 3 个新换版接口）、模板接口声明 Accept-Language、中文控制台 200 且含新控件 |
| S0 公版预热 | 6 | 初始公版正文/ETag/Vary；MISS→HIT；max-age 内源站仅 1 次 |
| S1 语言隔离与换版 | 14 | switch-mode 生效并失效缓存；zh-CN/zh-TW→zh，en-US/en-GB→en，fr-FR→公版兜底；三正文互不串；各语言仅首次回源 |
| S2 过期+304+6 并发单飞 | 16 | 真实 max-age=2 等 2.3s 过期；6 并发只 1 个源站请求（INM `"zh-1"`）；waiters=5；6 响应同为 304 committed；续期 TTL≈2s 后 HIT |
| S3 迟到 304 不回灌公版 | 17 | 公版复验挂起期间换 i18n → 释放后 304；发起方拿 PUB-v1 且 `..._GENERATION_REJECTED`；缓存无 default；拦截 +1；新请求无 INM MISS |
| S4 换版发公版 v2 + 4 并发 | 13 | 迟到 200 PUB-v2 被代次拒绝；4 调用方共享拒绝结果；缓存保持空；之后 MISS `"pub-2"`；源站恰 2 条 default 记录；中文桶仍 ZH-v1 |
| S5 慢回包旋钮 | 4 | 700ms 延迟实测 ≈0.70s 返回 EN-v1；关闭后 zh 请求毫秒级返回 ZH-v1 |
| **C1 并发换版回执隔离** | **25** | 3 轮双笔全字段异配置屏障并发：每笔回执 `effective_config`/`origin_state` 精确等于本笔；终态网关==源站且必为 A/B 完整元组之一（实测两轮 B 后拿锁、一轮 A 后拿锁，均一致）；顺序部分合并 5 步（只填 zh、只填 max_age、缺 mode、只填 mode 等）逐项断言沿用值；`switch-state` 历史/rev |
| **C2 慢下载跨越换版** | **22** | 闸门挂起的 zh 复验(INM zh-1)期间换版仅改 max-age=30：换版 **7ms** 返回且 removed=1；释放后 304 续用完整旧 ZH-v1、代次拒绝；回执后新 MISS 把 ZH-v1 与 **max-age=30** 一起缓存（快照 `max_age=30, expires_in_s=30.0`）；另一支路在途首拉挂起期间发 zh-v2/max40：释放得完整新 ZH-v2（`MISS_LATE_REJECTED`），回执后 MISS ZH-v2/`"zh-2"`/max40；未填 en 仍 EN-v1 |
| **C3 源站拒绝保持上一成功** | **16** | 先成功 G=(i18n, max25, pub9/zh7/en8) 并预热三桶；武装拒绝后换 R=(public,max1,v1) → HTTP **409** 且 `attempted_config=R`、`effective_config=G`、rev 不推进；源站状态仍 G、拒绝计数 +1；三桶缓存/ETag 原样保留；拒绝期间三终端均 HIT 旧模板且 `max-age=[25,25,25]`；清空缓存后三语言 MISS 回源仍得 ZH-v7/EN-v8/PUB-v9 并按 max25 回填；解除后 `{"mode":"public"}` 只改模式、版本/max-age 沿用 G，zh-CN 在 public 下取 PUB-v9 |
| **C4 换版不等慢下载** | **7** | 2500ms 慢下载 pending 时发换版 → **0.009s** 返回本笔配置 (i18n,max40,zh2)；慢请求约 2.5s 后完成并按原子换版后的完整新配置返回 ZH-v2（迟到提交拒绝）；随后新下载 MISS ZH-v2+max40；延迟关闭 |

### 5.2 修复前/后对照探针（本次缺陷的直接证据）

除确定性断言外，还用临时标准库探针做了两轮压力对照（原始日志归档于
`tests/results/switch-fix-*.txt`；持久化的可复现覆盖是上表 C1–C4）：

| 探针 | 修复前（基线代码） | 修复后（本次代码） |
|---|---|---|
| 12 轮屏障双笔换版（A=`i18n/111/{11,21,31}`，B=`public/222/{12,22,32}`），逐笔核对回执 `origin_state` 归属 | **12/12 轮串带**：如 B 回执顶层 `mode=public` 正确，但 `origin_state` 是 A 的 `(i18n,111,{11,21,31})`，第 1 轮还出现 A 的 public/zh + B 的 en 混合版本 | **0/12 轮串带**，两笔回执均精确匹配本笔 |
| 18s 交替换版 + 4 线程共 748 个 zh 请求（90ms 慢延迟）+ 高速轮询源站状态，检测混合三元组与线上错配 | 观测到混合源站元组 `('i18n', 10, 2)`（新 zh-v2+旧 max10）与 **`('i18n', 30, 1)`（新 max-age30+旧中文 ZH-v1，即题述症状）**；结论 `BUG REPRODUCED` | 混合元组 `[]`、线上 MISS 错配 `0`；结论 `no mixed pairing observed` |

> 说明：压力探针里“线上 MISS 错配”计数在基线上也是 0，因为既有 generation
> 代次机制通常会拦截跨换版的迟到提交；但**源站全局混合状态**被直接观测到，
> 证明非原子多次调用的窗口真实存在，且任何在该窗口完成状态读取的缓存未命中请求
> 都会得到混合配对——这正是本次把三元组收进源站原子端点 + 网关串行化要根除的。

### 5.3 本沙箱真实执行结果

- 环境：Linux x86_64（uid 1001，无 root/sudo），Python 3.11.2；依赖以引导的
  pip 安装到 `/tmp/label-pylibs`：`fastapi 0.115.6`、`uvicorn[standard] 0.34.0`、
  `httpx 0.28.1`（pydantic 2.14.4），与两份 `requirements.txt` 钉版一致；
  另用 PyYAML 6.0.4 校验 Compose、Node v22.23.4 `node --check` 校验控制台脚本。
- **正式链路运行**：`PYTHON=/tmp/label-work/pywrap bash tests/run_local.sh`
  （包装器仅注入 `PYTHONPATH=/tmp/label-pylibs`；脚本以与 Dockerfile 相同的
  `uvicorn app.main:app --host 127.0.0.1 --port 8001` 与
  `... --port 8000 --workers 1` 起全新进程、健康等待后跑自测并落盘）：
  退出码 **0**，`SELF-TEST RESULT: 144 passed / 0 failed / 144 checks`，
  完整日志 [`tests/results/self-test-output.txt`](tests/results/self-test-output.txt)。
- **稳定性复跑**：对同一套最终代码服务再连续运行两轮，均
  `144 passed / 0 failed`、退出码 0，日志见
  [`repeat-run-1.txt`](tests/results/repeat-run-1.txt)、
  [`repeat-run-2.txt`](tests/results/repeat-run-2.txt)；开发期间另有多轮
  144/144 运行（含一次测试断言笔误导致的 140/4，修正测试变量后全绿，
  失败仅为测试自身把请求体当状态快照比较，被测系统行为正确）。
- 修复前先在原始基线代码上运行过原 74 项套件：**74/74**（与归档的历史结果一致），
  证明既有 S0–S5 行为在重构后由新的 144 项套件原样覆盖且全部保持通过。
- 服务日志无 `Traceback`、无 5xx 访问行；C3 的 409 与 C2/C4 的
  `*_GENERATION_REJECTED / MISS_LATE_REJECTED` 均为设计内响应。
- 真实冒烟抓取的成功/拒绝回执 JSON 见第 4 节；关键耗时：闸门挂起期间换版
  **7ms**（C2-5）、2.5s 慢下载在途时换版 **0.009s**（C4-3）。
- `docker-compose.yml` 通过 YAML 解析：三个服务、构建上下文
  `./origin`、`./gateway`、`./tests`、端口/健康检查/`test` profile 结构完整；
  所有 Python 文件 `py_compile` 通过；控制台内联 JS `node --check` 通过。

> **如实记录（Docker 未执行）**：本沙箱没有 `docker`/`docker compose` 二进制、
> 无 `/var/run/docker.sock`、无 sudo，也没有 podman/containerd，因此未能在这里
> 实际 `docker compose build/up` 与运行 `selftest` 容器。Compose 路径的等价性由
> 以下事实支撑：镜像基于 `python:3.11-slim`、依赖钉版与本机实测完全相同、
> 启动命令与两份 Dockerfile 的 CMD 一致、Compose 网络内的
> `ORIGIN_BASE_URL=http://origin:8001` 在本机验证中仅替换为 `127.0.0.1`；
> `selftest` 镜像只 `COPY concurrency_check.py`，脚本仅用标准库（新增 C1–C4
> 同样如此）。在装有 Docker 的环境执行 3.1 节命令即可复现全部 144 项结果。

---

## 6. 修复内容与改动清单（本次交付）

### 6.1 需求逐条对照

| 任务要求 | 实现位置与方式 | 验证 |
|---|---|---|
| 两笔换版交错时成功回执不得带另一笔配置 | 网关 `SwitchManager` 锁内串行；回执返回本笔 `EffectiveConfig` 专属快照，不再回读全局 state | C1（25 断言）+ 12 轮探针 12/12→0/12 |
| 切中英文分版时缓存未命中终端不得拿旧中文模板却按新 max-age 缓存 | 源站新增原子 `/admin/switch`，mode/max-age/versions 同一无 await 临界区落盘，消除混合窗口；网关成功后统一代次失效 | C2 + 混合探针 `[('i18n',30,1)]`→`[]` |
| 每笔的模式、模板版本、max-age 一起生效；没填项沿用生效前值；回执返回该笔生效配置 | 合并器以“源站当前 state + 网关最近成功配置”为基线做缺省合并，整包下发；`mode` 也可缺省；回执 `effective_config` 即合并+应用结果 | C1-8..C1-14、C2、C3-14、合并保真探针 |
| 源站明确拒绝后终端仍按最近一次成功配置取模板 | 源站拒绝故障开关返回 409 且不改状态；网关对 `status>=400/ok=false/网络错误` 一律不提交、不失效缓存，回执 409 带 `effective_config`=上一成功态 | C3（16 断言，含 HIT 与清缓存 MISS 两路） |
| 换版无需等慢下载结束 | 换版临界区只含管理调用；模板路径不持换版锁；缓存失效同步且不等待 Future | C4（2.5s 慢下载在途，换版 9ms）、C2-5（闸门挂起时 7ms） |
| 切换中的下载可用完整旧/新配置；回执后下载按最新配置 | 既有快照+代次机制保留在途语义；原子换版保证状态读取点看到完整配置；回执后缓存已空，新 MISS 按新三元组入缓存 | C2-old/new 两条支路 22 断言、C4 |
| 用 Docker Compose 启动、沿用现有 API 演示 | compose 编排不变，`selftest` 自动跑扩展后的 144 项；`/docs` 与零依赖控制台保留并增强 | YAML 校验 + 本机同命令等价实测（Docker 运行时缺失，见 5.3/第 7 节） |
| 交付前核对、试跑三类场景、写明修复/结果/未完成项 | 全量 py_compile、JS 语法检查、4 轮以上 144/144、日志无 traceback；本文档与 results/ 证据 | 第 5、6、7 节 |

### 6.2 改动文件

```
origin/app/main.py                 改：新增 POST /admin/switch 原子换版（含 409 拒绝故障注入、
                                   switch_seq/history/rejections 与 snapshot 字段）、
                                   /admin/switch/reject-arm|release；reset 清除拒绝开关与历史；
                                   根路径 admin 列表更新
gateway/app/switch_state.py        新增：EffectiveConfig、SwitchManager
                                   （串行锁、缺省合并、源站基线只读同步、原子下发编排、
                                    成功提交+缓存失效、拒绝不推进/不失效、snapshot/history）
gateway/app/main.py                改：switch-mode 重写为 manager 编排（mode 改可选）；
                                   新增 GET /api/admin/switch-state；
                                   新增 /api/admin/origin/switch-reject/arm|release 透传；
                                   reset 与 manager 共用锁并对齐配置；publish/origin-config
                                   成功后同步 manager；模板响应新增 X-Config-Rev；
                                   OpenAPI 描述与模块文档更新
gateway/app/console.html           改：换版卡片增加 max-age 输入、拒绝武装/解除按钮、
                                   “当前生效配置”实时行；换版/发布/重置/自动刷新联动
tests/concurrency_check.py         改：新增 C1–C4 共 70 条断言与辅助函数；
                                   DOCS-2 关键路径扩到 16 个；场景注册与文档更新
tests/results/self-test-output.txt 重生成：run_local.sh 正式链路 144/144
tests/results/repeat-run-1.txt     重生成：稳定性复跑 144/144
tests/results/repeat-run-2.txt     重生成：稳定性复跑 144/144
tests/results/switch-fix-*.txt     新增 4 份修复前/后探针原始证据
README.md                          重写：修复设计、API、144 项结果、核对与未完成项
docker-compose.yml                 未改（现有编排与 selftest 命令直接覆盖新测试）
requirements*.txt / Dockerfile     未改（无新依赖；新模块仅用标准库 + 已有 httpx/FastAPI）
```

### 6.3 交付前核对记录

- 所有 Python 文件 `python -m py_compile` 通过；网关 app 可正常导入，路由表含
  4 个换版相关路径，OpenAPI 19 个路径。
- 控制台内联脚本抽取后 `node --check` 通过；`GET /` 返回 200 且包含新控件标记。
- `docker-compose.yml` PyYAML 解析通过（结构/上下文/健康检查/profile 完整）。
- 完整 144 项套件在最终代码上至少 4 次全绿：`run_local.sh` 正式链路 1 次、
  独立服务复跑 2 次（归档 repeat-1/2）、最终代码托管服务 1 次；开发期另有多轮。
- 服务日志无 Traceback、无意外 5xx；退出码均为 0。
- 未执行 `git commit`/`git push`（按约定仅在用户明确要求时提交）；工作区改动即
  6.2 所列文件。本仓库索引处于初始归档的“已暂存删除 + 工作区未跟踪”状态，
  所有修复均落在工作区文件中。

---

## 7. 未完成项与已知限制

1. **本沙箱仍未真实运行 Docker**：无 Docker 二进制/守护进程/sudo，Compose 构建与
   `selftest` 容器未实际执行；已用同版本钉版依赖 + 与 Dockerfile 一致的启动命令做
   本机进程等价实测（144/144），并静态校验 compose。目标环境执行
   `docker compose up --build` 与 `docker compose --profile test run --rm selftest`
   应得到相同结果；若目标环境 Docker Hub/PyPI 网络受限，需预备基础镜像与 wheel 缓存。
2. **换版串行化与配置状态仍是单进程内**：`SwitchManager` 的锁/rev/历史与缓存单飞
   一样只在单个网关 worker 事件循环内成立，Compose 固定 `--workers 1`。多副本/多
   worker 水平扩展时，需要把换版串行化与“最近成功配置”放到共享存储或引入配置中心
   /leader 选举，否则各副本可能各自合并、回执 rev 不一致，缓存单飞也会跨进程失效
   （同一语言可能在不同进程各发一次源站复验）。
3. **拒绝故障注入为样例级开关**：C3 自动化覆盖的是武装后源站返回 409 的明确拒绝；
   网关对 422 参数非法、5xx、连接重置/超时走同一“不提交不失效”分支（代码路径一致，
   且有 `OriginUpstreamError → 502` 处理器），但未为 500/断连新增确定性自动化场景；
   源站闸门有 30s 兜底超时。
4. **before/after 压力探针脚本未入库**：两份对照探针是 /tmp 临时脚本，归档的是其
   输出日志；可重复的永久回归是 `concurrency_check.py` 的 C1–C4（确定性闸门同步，
   随 Compose selftest 运行）。压力探针中“线上混合 MISS”在基线上也被代次机制
   大部分拦截，根因证据以源站混合状态轮询为准。
5. **语言匹配为简化契约**：`Accept-Language` 首标签前缀归一（`zh*`/`en*`/其余
   公版），未实现 RFC 4647 q 值加权与 `zh-Hant/zh-Hans` 细分；源站与网关共享同一
   约定，适合演练，生产应换完整内容协商库并按完整 header 值做 Vary 键。
6. **缓存新鲜度计算简化**：以“收到响应时刻 + max-age”为过期点，未校正
   `Date`/`Age`，未实现 `stale-while-revalidate`；网关对终端始终回 200 + ETag
   （不做终端条件请求）。本任务要求的 max-age 原子配对与 ETag 复验主路径已完整覆盖。
7. **Swagger UI 资源走 CDN**：离线浏览器里 `/docs` 的 swagger-ui 静态资源可能加载
   不全（`/docs` 本身与 `/openapi.json` 正常）；已提供零外部依赖的中文控制台 `GET /`
   完成全部操作（含本次新功能）。如需离线 `/docs`，可 vendored swagger-ui-dist。
8. **运维能力为样例级**：无鉴权/TLS/Prometheus/速率限制；`/api/admin/*` 与源站
   `:8001` 在 Compose 中对宿主暴露，仅用于本地演练，生产应收敛端口并加访问控制。
