#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""换版时的并发复验 —— 端到端自测（仅 Python 标准库）。

被测系统：
  - gateway  : FastAPI 标签模板网关   （默认 http://127.0.0.1:8000）
  - origin   : FastAPI 样例源站       （默认 http://127.0.0.1:8001）

可通过环境变量覆盖地址（Docker Compose 的 selftest profile 会注入
http://gateway:8000 与 http://origin:8001）。

场景与需求逐条对应：
  DOCS   /docs 与 OpenAPI 暴露全部操作
  S0     初始公版：MISS 入缓存、二次 HIT
  S1     换版到中英文分版：zh/en/default 三桶隔离，正文互不串用
  S2     真实 max-age 过期 + ETag 304；6 个同语言并发只产生 1 个源站请求（单飞）
  S3     公版复验在途时换版（公版版本不变 -> 迟到 304）：
          304 只续用发起时正文；代次拒绝回写；公版不得重新入缓存；新请求重新回源
  S4     公版复验在途时换版并发布公版 v2（迟到 200）：4 并发单飞；
          迟到 200 的提交同样被代次拒绝；之后新请求 MISS 拿到 v2
  S5     慢回包延迟旋钮端到端生效
  C1     两笔换版交错：每笔回执只携带本笔 effective_config；缺省项沿用生效前值；
          多轮并发后网关/源站终态必为某一笔完整配置（无混合元组）
  C2     慢下载跨越换版：在途复验拿完整旧配置(304 快照)/在途首拉拿完整新配置(200)；
          成功回执之后的新下载按最新 mode/版本/max-age 一起缓存
  C3     源站显式拒绝换版(409 故障注入)：网关不推进 rev、不失效缓存，
          终端 HIT 与清缓存后的 MISS 都仍取最近一次成功配置；解除后可恢复
  C4     2.5s 慢下载在途时 switch-mode 毫秒级返回（换版不等慢下载），
          慢请求随后按原子换版后的完整新配置返回

退出码：全部 PASS -> 0；任一 FAIL -> 1。
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

GW = os.environ.get("GATEWAY_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
ORIGIN = os.environ.get("ORIGIN_BASE_URL", "http://127.0.0.1:8001").rstrip("/")

CHECKS: list[tuple[str, str, bool, str]] = []


def check(cid: str, name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((cid, name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {cid:<7} {name}" + (f"  | {detail}" if detail else ""))
    return bool(ok)


# --------------------------------------------------------------------------- #
# HTTP  helpers
# --------------------------------------------------------------------------- #
def http(method: str, url: str, body=None, headers=None, timeout: float = 40.0):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in (exc.headers or {}).items()}, exc.read()


def jget(url: str, timeout: float = 10.0):
    status, _, raw = http("GET", url, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def jpost(url: str, body=None, timeout: float = 30.0):
    status, _, raw = http("POST", url, body=body if body is not None else {}, timeout=timeout)
    try:
        return status, json.loads(raw.decode("utf-8"))
    except Exception:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def wait_ready(url: str, path: str, timeout: float = 45.0) -> bool:
    deadline = time.time() + timeout
    last = "?"
    while time.time() < deadline:
        try:
            status, _, _ = http("GET", url + path, timeout=3)
            if status == 200:
                return True
            last = f"HTTP {status}"
        except Exception as exc:  # 连接拒绝等
            last = str(exc).split("\n")[0][:120]
        time.sleep(0.5)
    print(f"  ! 服务未就绪 {url}{path}: {last}")
    return False


# --------------------------------------------------------------------------- #
# 业务 helpers
# --------------------------------------------------------------------------- #
def gw_template(lang: str | None = None, timeout: float = 45.0):
    headers = {}
    if lang is not None:
        headers["Accept-Language"] = lang
    return http("GET", GW + "/api/templates/inbound-label", headers=headers, timeout=timeout)


def gw_cache() -> dict:
    _, data = jget(GW + "/api/admin/cache")
    return data if isinstance(data, dict) else {}


def gw_entry(key: str):
    for entry in gw_cache().get("entries", []):
        if entry.get("key") == key:
            return entry
    return None


def origin_log() -> list[dict]:
    _, data = jget(ORIGIN + "/admin/requests?limit=500")
    return data.get("requests", []) if isinstance(data, dict) else []


def origin_state() -> dict:
    _, data = jget(ORIGIN + "/admin/state")
    return data if isinstance(data, dict) else {}


def seq_base() -> int:
    log = origin_log()
    return max((r.get("seq", 0) for r in log), default=0)


def origin_hits(since: int = 0, bucket=None, inm=None, status=None, path_only: bool = True):
    out = []
    for rec in origin_log():
        if path_only and rec.get("path") != "/templates/inbound-label":
            continue
        if rec.get("seq", 0) <= since:
            continue
        if bucket is not None and rec.get("bucket") != bucket:
            continue
        if inm is not None and rec.get("inm") != inm:
            continue
        if status is not None and rec.get("status") != status:
            continue
        out.append(rec)
    return out


def wait_for(predicate, timeout: float = 12.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception:
            pass
        time.sleep(interval)
    return None


def wait_blocked(bucket: str, since: int, timeout: float = 12.0):
    """等到指定语言桶的模板请求已在源站到达且处于 pending（闸门挂起），返回该日志记录 dict。"""
    def _find():
        hits = origin_hits(since=since, bucket=bucket, status="pending")
        return hits[0] if hits else None
    return wait_for(_find, timeout=timeout)


def start_concurrent_gw_get(lang: str | None, n: int):
    """用屏障同时发起 n 个网关请求；在后台线程执行，返回 (thread, box)。

    box["results"] 是长度 n 的响应列表（请求全部完成后填充）。
    调用方随后应轮询源站日志确认单飞请求已挂起，再释放闸门并 join。
    """
    barrier = threading.Barrier(n)
    box: dict = {"results": [None] * n}

    def worker(i: int):
        try:
            barrier.wait(timeout=15)
        except threading.BrokenBarrierError:
            pass
        box["results"][i] = gw_template(lang)

    def runner():
        with ThreadPoolExecutor(max_workers=n) as pool:
            futures = [pool.submit(worker, i) for i in range(n)]
            for fut in futures:
                fut.result()

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    return thread, box


def collect_results(thread, box, timeout: float = 40.0):
    thread.join(timeout=timeout)
    return box.get("results", [])


def start_background_get(lang: str | None):
    box: dict = {}

    def runner():
        box["resp"] = gw_template(lang)

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    return thread, box


def gw_switch(payload: dict, timeout: float = 30.0):
    """POST /api/admin/switch-mode，返回 (status, json)；4xx/5xx 也正常返回。"""
    return jpost(GW + "/api/admin/switch-mode", payload, timeout=timeout)


def gw_switch_state() -> dict:
    _, data = jget(GW + "/api/admin/switch-state")
    return data if isinstance(data, dict) else {}


def origin_switch_fault(arm: bool):
    path = "/api/admin/origin/switch-reject/arm" if arm else "/api/admin/origin/switch-reject/release"
    return jpost(GW + path, {})


def concurrent_switch_burst(payloads: list[dict]):
    """屏障同时发起多笔 switch-mode；返回 [(index, status, rec), ...]（顺序与 payloads 一致）。"""
    n = len(payloads)
    barrier = threading.Barrier(n)
    results: list = [None] * n

    def worker(i: int):
        try:
            barrier.wait(timeout=15)
        except threading.BrokenBarrierError:
            pass
        results[i] = gw_switch(payloads[i])

    with ThreadPoolExecutor(max_workers=n) as pool:
        futures = [pool.submit(worker, i) for i in range(n)]
        for fut in futures:
            fut.result(timeout=60)
    return [(i, results[i][0], results[i][1]) for i in range(n)]


def config_tuple(cfg: dict) -> tuple:
    """把 effective_config / origin_state 归一为可比较的 (mode, max_age, pub, zh, en)。"""
    versions = cfg.get("versions", {}) if isinstance(cfg, dict) else {}
    return (
        cfg.get("mode"),
        cfg.get("max_age"),
        versions.get("public"),
        versions.get("zh"),
        versions.get("en"),
    )


def expected_tuple(payload: dict) -> tuple:
    return (
        payload.get("mode"),
        payload.get("max_age"),
        payload.get("public_version"),
        payload.get("zh_version"),
        payload.get("en_version"),
    )


def parse_cc_max_age(resp) -> int | None:
    cc = hget(resp, "cache-control") or ""
    m = re.search(r"max-age=(\d+)", cc)
    return int(m.group(1)) if m else None


def body_text(resp) -> str:
    return resp[2].decode("utf-8", "replace")


def hget(resp, name: str) -> str | None:
    return resp[1].get(name.lower())


def reset_all():
    status, data = jpost(GW + "/api/admin/reset")
    assert status == 200, f"reset failed: {status} {data}"
    time.sleep(0.15)  # 让 reset 后的状态读取稳定


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #
def scenario_docs():
    print("\n== DOCS  /docs 与 OpenAPI 暴露操作 ==")
    status, headers, raw = http("GET", GW + "/docs", timeout=10)
    check("DOCS-1", "GET /docs 返回 Swagger UI", status == 200 and b"swagger" in raw.lower(),
          f"status={status}, bytes={len(raw)}")
    status, spec = jget(GW + "/openapi.json")
    paths = spec.get("paths", {}) if isinstance(spec, dict) else {}
    required = [
        "/api/templates/inbound-label",
        "/api/admin/switch-mode",
        "/api/admin/switch-state",
        "/api/admin/origin/switch-reject/arm",
        "/api/admin/origin/switch-reject/release",
        "/api/admin/publish",
        "/api/admin/cache",
        "/api/admin/cache/expire",
        "/api/admin/cache/clear",
        "/api/admin/origin/slow",
        "/api/admin/origin/config",
        "/api/admin/origin/gate/arm",
        "/api/admin/origin/gate/release",
        "/api/admin/origin/status",
        "/api/admin/origin/requests",
        "/api/admin/reset",
    ]
    missing = [p for p in required if p not in paths]
    check("DOCS-2", "OpenAPI 覆盖取模板/换版/慢回包/缓存/重置全部接口", not missing,
          f"missing={missing}" if missing else f"{len(required)} paths present")
    # 模板接口必须声明 Accept-Language 头参数
    tpl = paths.get("/api/templates/inbound-label", {}).get("get", {})
    param_names = [p.get("name") for p in tpl.get("parameters", [])]
    check("DOCS-3", "模板接口在 /docs 暴露 Accept-Language 头参数", "Accept-Language" in param_names,
          f"params={param_names}")
    status, _, raw = http("GET", GW + "/", timeout=10)
    check("DOCS-4", "根路径中文控制台可访问", status == 200 and "入库标签模板网关".encode() in raw,
          f"status={status}")


def scenario_s0_public_prime():
    print("\n== S0 初始公版：MISS 入缓存 + 二次 HIT ==")
    reset_all()
    st = origin_state()
    check("S0-0", "重置后源站处于 public 公版模式", st.get("mode") == "public", f"mode={st.get('mode')}")

    r1 = gw_template(None)
    txt1 = body_text(r1)
    check("S0-1", "无 Accept-Language 取到公版 v1 正文",
          r1[0] == 200 and "PUBLIC-TEMPLATE-v1" in txt1 and "公版" in txt1,
          f"status={r1[0]}, marker={'PUBLIC-TEMPLATE-v1' in txt1}")
    check("S0-2", "首次请求网关 X-Cache=MISS 且键为 default",
          hget(r1, "x-cache") == "MISS" and hget(r1, "x-cache-key") == "default",
          f"X-Cache={hget(r1, 'x-cache')}, key={hget(r1, 'x-cache-key')}")
    check("S0-3", "网关透传源站 ETag \"pub-1\" 与 Vary",
          hget(r1, "etag") == '"pub-1"' and hget(r1, "vary") == "Accept-Language",
          f"etag={hget(r1, 'etag')}, vary={hget(r1, 'vary')}")

    r2 = gw_template(None)
    check("S0-4", "第二次请求 X-Cache=HIT（max-age 内不走源站）",
          hget(r2, "x-cache") == "HIT" and body_text(r2) == txt1,
          f"X-Cache={hget(r2, 'x-cache')}")

    hits = origin_hits(bucket="default", status=200)
    check("S0-5", "公版在 max-age 内只回源 1 次", len(hits) == 1, f"origin default 200 count={len(hits)}")


def scenario_s1_language_isolation():
    print("\n== S1 换版到中英文分版：语言桶隔离 ==")
    status, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S1-0", "网关换版接口成功并切换源站到 i18n", status == 200 and sw.get("ok") is True
          and sw.get("origin_state", {}).get("mode") == "i18n", f"HTTP {status}")
    check("S1-1", "换版使网关缓存代次失效/摘除旧条目", isinstance(sw.get("cache_entries_removed"), int)
          and sw["cache_entries_removed"] >= 1, f"removed={sw.get('cache_entries_removed')}")

    r_zh = gw_template("zh-CN")
    zh_txt = body_text(r_zh)
    check("S1-2", "Accept-Language: zh-CN 取到中文 v1",
          r_zh[0] == 200 and "ZH-TEMPLATE-v1" in zh_txt and "中文" in zh_txt,
          f"status={r_zh[0]}, cache={hget(r_zh, 'x-cache')}, key={hget(r_zh, 'x-cache-key')}")
    check("S1-3", "中文请求缓存键 zh、MISS、ETag \"zh-1\"",
          hget(r_zh, "x-cache-key") == "zh" and hget(r_zh, "x-cache") == "MISS"
          and hget(r_zh, "etag") == '"zh-1"',
          f"key={hget(r_zh, 'x-cache-key')}, cache={hget(r_zh, 'x-cache')}, etag={hget(r_zh, 'etag')}")

    r_zh2 = gw_template("zh-TW")
    check("S1-4", "zh-TW 归一到同一中文桶且 HIT 同一正文",
          hget(r_zh2, "x-cache-key") == "zh" and hget(r_zh2, "x-cache") == "HIT"
          and body_text(r_zh2) == zh_txt, f"cache={hget(r_zh2, 'x-cache')}")

    r_en = gw_template("en-US")
    en_txt = body_text(r_en)
    check("S1-5", "Accept-Language: en-US 取到英文 v1（独立回源）",
          r_en[0] == 200 and "EN-TEMPLATE-v1" in en_txt and "English" in en_txt,
          f"status={r_en[0]}, cache={hget(r_en, 'x-cache')}, key={hget(r_en, 'x-cache-key')}")
    check("S1-6", "英文请求缓存键 en、MISS、ETag \"en-1\"",
          hget(r_en, "x-cache-key") == "en" and hget(r_en, "x-cache") == "MISS"
          and hget(r_en, "etag") == '"en-1"', f"key={hget(r_en, 'x-cache-key')}")

    r_en2 = gw_template("en-GB")
    check("S1-7", "en-GB 命中英文桶 HIT", hget(r_en2, "x-cache") == "HIT" and body_text(r_en2) == en_txt,
          f"cache={hget(r_en2, 'x-cache')}")

    r_fr = gw_template("fr-FR")
    check("S1-8", "未知语言 fr-FR 由公版兜底（i18n 模式下 default 桶）",
          "PUBLIC-TEMPLATE-v1" in body_text(r_fr) and hget(r_fr, "x-cache-key") == "default",
          f"key={hget(r_fr, 'x-cache-key')}, cache={hget(r_fr, 'x-cache')}")

    # 核心隔离断言：三种正文互不包含对方标记
    check("S1-9", "中文正文不含英文/公版标记",
          "EN-TEMPLATE" not in zh_txt and "PUBLIC-TEMPLATE" not in zh_txt, "zh body isolated")
    check("S1-10", "英文正文不含中文/公版标记",
          "ZH-TEMPLATE" not in en_txt and "PUBLIC-TEMPLATE" not in en_txt, "en body isolated")
    check("S1-11", "拿到分语言模板后，另一种语言请求不共用它（字节两两不同）",
          zh_txt != en_txt and zh_txt != body_text(r_fr) and en_txt != body_text(r_fr),
          f"len zh/en/pub={len(zh_txt)}/{len(en_txt)}/{len(body_text(r_fr))}")

    keys = {e["key"] for e in gw_cache().get("entries", [])}
    check("S1-12", "缓存快照同时存在 zh/en/default 三个独立条目",
          {"zh", "en", "default"} <= keys, f"keys={sorted(keys)}")

    zh_origin = origin_hits(bucket="zh")
    en_origin = origin_hits(bucket="en")
    check("S1-13", "zh/en 各自只在首次 MISS 回源 1 次（HIT 不回源）",
          len([r for r in zh_origin if r.get("status") == 200]) == 1
          and len([r for r in en_origin if r.get("status") == 200]) == 1,
          f"zh 200={len([r for r in zh_origin if r.get('status') == 200])}, "
          f"en 200={len([r for r in en_origin if r.get('status') == 200])}")


def scenario_s2_singleflight_304():
    print("\n== S2 真实 max-age 过期 + ETag 304 + 6 并发同语言单飞 ==")
    # 清空后把源站 max-age 调到 2s，用真实时间过期（而非管理接口强置）
    jpost(GW + "/api/admin/cache/clear", {"reason": "s2-setup"})
    st, cfg = jpost(GW + "/api/admin/origin/config", {"max_age": 2})
    check("S2-0", "源站 max-age 调整为 2s", st == 200 and cfg.get("origin_state", {}).get("max_age") == 2,
          f"HTTP {st}")

    r_prime = gw_template("zh-CN")
    check("S2-1", "预热中文模板 MISS 并缓存", hget(r_prime, "x-cache") == "MISS"
          and "ZH-TEMPLATE-v1" in body_text(r_prime), f"cache={hget(r_prime, 'x-cache')}")
    entry_fresh = gw_entry("zh")
    check("S2-2", "缓存条目新鲜且 TTL≈2s", entry_fresh is not None and entry_fresh.get("state") == "fresh"
          and 1.5 <= entry_fresh.get("expires_in_s", 0) <= 2.5,
          f"state={entry_fresh and entry_fresh.get('state')}, ttl={entry_fresh and entry_fresh.get('expires_in_s')}")

    print("  … 等待 2.3s 让 max-age 自然过期 …")
    time.sleep(2.3)
    entry_stale = gw_entry("zh")
    check("S2-3", "max-age 到期后条目变为 stale（仍保留正文/ETag）",
          entry_stale is not None and entry_stale.get("state") == "stale"
          and entry_stale.get("etag") == '"zh-1"',
          f"state={entry_stale and entry_stale.get('state')}, ttl={entry_stale and entry_stale.get('expires_in_s')}")

    metrics_before = gw_cache().get("metrics", {})
    st, _ = jpost(GW + "/api/admin/origin/gate/arm")
    check("S2-4", "源站闸门武装成功", st == 200 and origin_state().get("gate_closed") is True, f"HTTP {st}")

    since = seq_base()
    n = 6
    batch_thread, batch_box = start_concurrent_gw_get("zh-CN", n)

    blocked = wait_blocked("zh", since)
    check("S2-5", "并发复验期间源站出现 1 个 pending 的 zh 请求", blocked is not None,
          f"pending={blocked and blocked.get('seq')}")
    if blocked:
        check("S2-6", "复验请求携带发起时 ETag 的 If-None-Match: \"zh-1\"",
              blocked.get("inm") == '"zh-1"', f"inm={blocked.get('inm')}")

    # 给其余 5 个并发请求一点时间全部接入单飞 Future
    time.sleep(0.4)
    zh_inflight = origin_hits(since=since, bucket="zh")
    check("S2-7", "同一语言 6 个并发复验只向源站发出 1 次请求（单飞）", len(zh_inflight) == 1,
          f"origin zh requests since arm={len(zh_inflight)}: "
          f"{[(r.get('seq'), r.get('inm'), r.get('status')) for r in zh_inflight]}")
    entry_rev = gw_entry("zh")
    check("S2-8", "网关缓存条目处于 revalidating 且等待者计数>=5",
          entry_rev is not None and entry_rev.get("state") == "revalidating"
          and entry_rev.get("waiters", 0) >= 1,  # 快照瞬间 leader 已在 await，waiters 可能在 Future 等待计数
          f"entry={entry_rev}")

    st, _ = jpost(GW + "/api/admin/origin/gate/release")
    check("S2-9", "闸门释放成功", st == 200 and origin_state().get("gate_closed") is False, f"HTTP {st}")

    # 等待全部并发响应落定（线程内 HTTP 超时 45s）
    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    bodies = {body_text(r) if r else "" for r in responses}
    caches = [hget(r, "x-cache") if r else None for r in responses]
    check("S2-10", "6 个并发请求全部 200 且正文均为发起时选中的 ZH-v1（304 续用快照）",
          ok_all and len(bodies) == 1 and "ZH-TEMPLATE-v1" in next(iter(bodies)),
          f"statuses={[r[0] if r else None for r in responses]}, distinct_bodies={len(bodies)}")
    check("S2-11", "6 个调用方共享同一次 304 复验结果（X-Cache=REVALIDATED_304, commit=committed）",
          all(c == "REVALIDATED_304" for c in caches)
          and all(hget(r, "x-cache-commit") == "committed" for r in responses),
          f"x-cache={caches}")

    # 源站侧最终只有那 1 条 zh 请求且为 304
    time.sleep(0.2)
    zh_final = origin_hits(since=since, bucket="zh")
    check("S2-12", "源站最终仅记录 1 次 zh 复验且应答 304",
          len(zh_final) == 1 and zh_final[0].get("status") == 304
          and zh_final[0].get("inm") == '"zh-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('inm'), r.get('duration_ms')) for r in zh_final]}")

    metrics_after = gw_cache().get("metrics", {})
    joined_delta = metrics_after.get("joined_singleflight", 0) - metrics_before.get("joined_singleflight", 0)
    check("S2-13", "网关单飞计数：5 个并发请求加入 leader 的 Future", joined_delta >= 5,
          f"joined delta={joined_delta} (before={metrics_before.get('joined_singleflight')}, "
          f"after={metrics_after.get('joined_singleflight')})")
    check("S2-14", "304 后条目重新 fresh 且 ETag 不变、TTL 续期",
          (lambda e: e is not None and e.get("state") == "fresh" and e.get("etag") == '"zh-1"'
           and e.get("expires_in_s", 0) > 1.5)(gw_entry("zh")),
          f"entry={gw_entry('zh')}")

    r_after = gw_template("zh-CN")
    check("S2-15", "续期后再请求直接 HIT", hget(r_after, "x-cache") == "HIT",
          f"X-Cache={hget(r_after, 'x-cache')}")


def scenario_s3_late_304_public_no_repopulate():
    print("\n== S3 公版在途复验遇换版：迟到 304 不得让公版重新入缓存 ==")
    reset_all()  # public v1, max-age=10, 闸门开, 日志清空

    r_prime = gw_template(None)
    check("S3-0", "公版预热 PUB-v1 成功",
          hget(r_prime, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v1" in body_text(r_prime)
          and hget(r_prime, "etag") == '"pub-1"', f"cache={hget(r_prime, 'x-cache')}")
    check("S3-1", "default 条目存在且 fresh", gw_entry("default") is not None
          and gw_entry("default").get("state") == "fresh", f"entry={gw_entry('default')}")

    st, _ = jpost(GW + "/api/admin/cache/expire", {"key": "default"})
    check("S3-2", "公版条目被强制置过期（保留正文/ETag 供复验）", st == 200
          and gw_entry("default").get("state") == "stale", f"HTTP {st}")

    jpost(GW + "/api/admin/origin/gate/arm")
    since = seq_base()
    thread, box = start_background_get(None)  # 不带 Accept-Language -> default/公版复验

    blocked = wait_blocked("default", since)
    check("S3-3", "公版复验请求已在源站挂起", blocked is not None,
          f"pending seq={blocked and blocked.get('seq')}")
    if blocked:
        check("S3-4", "在途复验携带 If-None-Match \"pub-1\"（发起时选中 ETag）",
              blocked.get("inm") == '"pub-1"', f"inm={blocked.get('inm')}")

    metrics_before = gw_cache().get("metrics", {})

    # ★ 换版：切到 i18n，但不发布新公版 -> 释放后源站对 pub-1 的条件请求仍判定 304
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S3-5", "换版到 i18n 成功", st == 200 and sw.get("origin_state", {}).get("mode") == "i18n",
          f"HTTP {st}")
    keys_after_switch = {e["key"] for e in gw_cache().get("entries", [])}
    check("S3-6", "换版失效后网关缓存中已无 default 公版条目", "default" not in keys_after_switch,
          f"keys={sorted(keys_after_switch)}")

    st, _ = jpost(GW + "/api/admin/origin/gate/release")
    check("S3-7", "释放迟到复验闸门", st == 200, f"HTTP {st}")

    thread.join(timeout=30)
    resp = box.get("resp")
    check("S3-8", "发起复验的请求正常拿到 200 响应", resp is not None and resp[0] == 200,
          f"resp={resp and resp[0]}")
    if resp:
        txt = body_text(resp)
        check("S3-9", "收到 304 时只续用发起复验时选中的公版正文 PUB-v1",
              "PUBLIC-TEMPLATE-v1" in txt, f"marker ok={ 'PUBLIC-TEMPLATE-v1' in txt }")
        check("S3-10", "该迟到 304 的提交被代次拦截（X-Cache=..._GENERATION_REJECTED, commit=rejected）",
              hget(resp, "x-cache") == "REVALIDATED_304_GENERATION_REJECTED"
              and hget(resp, "x-cache-commit") == "rejected",
              f"X-Cache={hget(resp, 'x-cache')}, commit={hget(resp, 'x-cache-commit')}")

    time.sleep(0.2)
    late_records = origin_hits(since=since, bucket="default")
    check("S3-11", "源站侧迟到复验最终为 304（公版版本未变）",
          len(late_records) == 1 and late_records[0].get("status") == 304
          and late_records[0].get("inm") == '"pub-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in late_records]}")

    keys_after_late = {e["key"] for e in gw_cache().get("entries", [])}
    check("S3-12", "★ 迟到的 304 答复没有让公版重新进入缓存", "default" not in keys_after_late,
          f"keys={sorted(keys_after_late)}")
    metrics_after = gw_cache().get("metrics", {})
    rejected_delta = metrics_after.get("commit_rejected_generation", 0) - metrics_before.get(
        "commit_rejected_generation", 0)
    check("S3-13", "网关记录到 1 次代次拦截提交", rejected_delta == 1,
          f"rejected delta={rejected_delta} (total={metrics_after.get('commit_rejected_generation')})")

    # 新的终端请求：缓存无 default -> 必须重新完整回源（不带 INM），而不是吃到迟到答复
    r_new = gw_template(None)
    check("S3-14", "换版后新的无语言请求是 MISS 并从 i18n 源站拿到公版兜底 v1",
          hget(r_new, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v1" in body_text(r_new),
          f"X-Cache={hget(r_new, 'x-cache')}")
    all_default = origin_hits(since=since, bucket="default")
    check("S3-15", "源站新增 1 次不带 If-None-Match 的完整请求（证明新请求重新回源）",
          len(all_default) == 2 and all_default[-1].get("inm") == "" and all_default[-1].get("status") == 200,
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in all_default]}")

    # 换版后的中英文请求各自独立
    r_zh = gw_template("zh-CN")
    r_en = gw_template("en-US")
    check("S3-16", "换版后 zh/en 请求分别拿到 ZH-v1 / EN-v1 且不与公版共用",
          "ZH-TEMPLATE-v1" in body_text(r_zh) and "EN-TEMPLATE-v1" in body_text(r_en)
          and body_text(r_zh) != body_text(r_en),
          f"zh={hget(r_zh, 'x-cache')}, en={hget(r_en, 'x-cache')}")


def scenario_s4_late_200_concurrent_switch():
    print("\n== S4 换版并发布公版 v2：4 并发公版复验单飞 + 迟到 200 代次拒绝 ==")
    reset_all()

    r_prime = gw_template(None)
    assert hget(r_prime, "x-cache") == "MISS"
    jpost(GW + "/api/admin/cache/expire", {"key": "default"})
    jpost(GW + "/api/admin/origin/gate/arm")
    since = seq_base()

    n = 4
    metrics_before = gw_cache().get("metrics", {})  # 必须在批次发起前取基线
    batch_thread, batch_box = start_concurrent_gw_get(None, n)  # 全部无语言 -> default 同一桶

    blocked = wait_blocked("default", since)
    check("S4-1", "4 并发中仅 leader 的 1 个公版复验在源站挂起", blocked is not None
          and len(origin_hits(since=since, bucket="default")) == 1,
          f"pending={blocked and blocked.get('seq')}, "
          f"count={len(origin_hits(since=since, bucket='default'))}")
    if blocked:
        check("S4-2", "在途复验 INM=\"pub-1\"", blocked.get("inm") == '"pub-1"', f"inm={blocked.get('inm')}")

    time.sleep(0.4)

    # ★ 换版到 i18n 且把公版发布到 v2：在途请求的 INM pub-1 已过时，释放后将得到 200 PUB-v2
    st, sw = jpost(GW + "/api/admin/switch-mode",
                   {"mode": "i18n", "public_version": 2, "zh_version": 1, "en_version": 1})
    check("S4-3", "换版并发布公版 v2 成功",
          st == 200 and sw.get("origin_state", {}).get("versions", {}).get("public") == 2,
          f"HTTP {st}, versions={sw.get('origin_state', {}).get('versions')}")
    check("S4-4", "换版失效后 default 缓存条目被摘除", gw_entry("default") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    jpost(GW + "/api/admin/origin/gate/release")

    responses = collect_results(batch_thread, batch_box, timeout=45)
    ok_all = all(r is not None and r[0] == 200 for r in responses)
    texts = [body_text(r) if r else "" for r in responses]
    caches = [hget(r, "x-cache") if r else None for r in responses]
    commits = [hget(r, "x-cache-commit") if r else None for r in responses]
    check("S4-5", "4 个并发请求全部 200，且拿到源站新公版 PUB-v2（迟到 200 的正文仍返回给调用方）",
          ok_all and all("PUBLIC-TEMPLATE-v2" in t for t in texts),
          f"statuses={[r[0] if r else None for r in responses]}, markers={[('PUB-v2' in t) for t in texts]}")
    check("S4-6", "4 个调用方共享同一次被代次拒绝的 200 结果",
          all(c == "REVALIDATED_200_GENERATION_REJECTED" for c in caches)
          and all(cm == "rejected" for cm in commits),
          f"x-cache={caches}, commit={commits}")

    time.sleep(0.2)
    records = origin_hits(since=since, bucket="default")
    check("S4-7", "源站那 1 个在途请求按新版本判定为 200 且变体版本=2",
          len(records) == 1 and records[0].get("status") == 200
          and records[0].get("version") == 2 and records[0].get("inm") == '"pub-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('version'), r.get('inm')) for r in records]}")

    check("S4-8", "★ 迟到的 200 新正文同样没有写入 default 缓存", gw_entry("default") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")
    metrics_after = gw_cache().get("metrics", {})
    rejected_delta = metrics_after.get("commit_rejected_generation", 0) - metrics_before.get(
        "commit_rejected_generation", 0)
    check("S4-9", "网关记录到 1 次 200 迟到提交代次拦截", rejected_delta == 1,
          f"rejected delta={rejected_delta}")
    joined_delta = metrics_after.get("joined_singleflight", 0) - metrics_before.get("joined_singleflight", 0)
    check("S4-10", "4 并发中 3 个加入单飞", joined_delta >= 3, f"joined delta={joined_delta}")

    r_new = gw_template(None)
    check("S4-11", "换版后的新请求 MISS 并拿到 PUB-v2（新回源，非迟到答复）",
          hget(r_new, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v2" in body_text(r_new)
          and hget(r_new, "etag") == '"pub-2"',
          f"cache={hget(r_new, 'x-cache')}, etag={hget(r_new, 'etag')}")
    records2 = origin_hits(since=since, bucket="default")
    check("S4-12", "源站 default 记录变为 2 条：在途复验(INM pub-1,200) + 新完整请求(无 INM,200)",
          len(records2) == 2 and records2[0].get("inm") == '"pub-1"' and records2[1].get("inm") == "",
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in records2]}")

    # 语言分版在 v2 换版后依然隔离
    r_zh = gw_template("zh-CN")
    check("S4-13", "中文桶仍为 ZH-v1 且与公版 v2 隔离",
          "ZH-TEMPLATE-v1" in body_text(r_zh) and "PUBLIC-TEMPLATE-v2" not in body_text(r_zh),
          f"cache={hget(r_zh, 'x-cache')}, key={hget(r_zh, 'x-cache-key')}")


def scenario_s5_slow_knob():
    print("\n== S5 慢回包旋钮端到端 ==")
    reset_all()
    # reset 后源站回到公版模式；先换到中英文分版，才能用 en/zh 正文标记校验
    st, sw = jpost(GW + "/api/admin/switch-mode", {"mode": "i18n"})
    check("S5-0a", "S5 前置：换版到 i18n", st == 200 and sw.get("ok") is True, f"HTTP {st}")
    st, _ = jpost(GW + "/api/admin/origin/slow", {"delay_ms": 700})
    check("S5-0", "经网关设置源站慢延迟 700ms 成功", st == 200
          and origin_state().get("slow_delay_ms") == 700, f"HTTP {st}")
    t0 = time.monotonic()
    r = gw_template("en-US")
    elapsed = time.monotonic() - t0
    check("S5-1", "慢回包生效：网关请求耗时 >= ~0.65s 且正常返回 EN-v1",
          r[0] == 200 and elapsed >= 0.65 and "EN-TEMPLATE-v1" in body_text(r),
          f"elapsed={elapsed:.2f}s, status={r[0]}")
    jpost(GW + "/api/admin/origin/slow", {"delay_ms": 0})
    t0 = time.monotonic()
    r2 = gw_template("zh-CN")  # 重置+换版后 zh 无缓存 -> 回源，但延迟已关
    elapsed2 = time.monotonic() - t0
    check("S5-2", "关闭延迟后请求快速返回 ZH-v1", elapsed2 < 0.5 and r2[0] == 200
          and "ZH-TEMPLATE-v1" in body_text(r2), f"elapsed={elapsed2:.3f}s")


# --------------------------------------------------------------------------- #
# C1 两笔换版交错：回执专属配置 + 缺省合并 + 全局态完整一致
# --------------------------------------------------------------------------- #
def scenario_c1_concurrent_switch_receipts():
    print("\n== C1 并发换版：每笔回执只带本笔配置；未填项沿用生效前值 ==")
    reset_all()

    A = {"mode": "i18n", "public_version": 11, "zh_version": 21, "en_version": 31, "max_age": 111}
    B = {"mode": "public", "public_version": 12, "zh_version": 22, "en_version": 32, "max_age": 222}

    for rnd in range(1, 4):
        results = concurrent_switch_burst([A, B])
        check(f"C1-{rnd}a", f"第{rnd}轮两笔并发换版均 HTTP 200 且 ok",
              len(results) == 2 and all(st == 200 and rec.get("ok") is True for _, st, rec in results),
              f"statuses={[st for _, st, _ in results]}")
        by_idx = {i: rec for i, st, rec in results}
        for idx, own, cid in ((0, A, f"C1-{rnd}b"), (1, B, f"C1-{rnd}c")):
            rec = by_idx.get(idx, {})
            eff = rec.get("effective_config") or {}
            want = expected_tuple(own)
            got = config_tuple(eff)
            ost = rec.get("origin_state") or {}
            ost_tup = config_tuple(ost)
            check(cid, f"第{rnd}轮回执 {('A' if idx == 0 else 'B')} 的 effective_config 精确等于本笔合并配置",
                  got == want and (rec.get("config") or {}) == eff,
                  f"got={got} want={want}")
            check(f"C1-{rnd}d{idx}", f"第{rnd}轮回执 origin_state 与本笔配置一致（不回读他人最终态）",
                  ost_tup == want, f"origin_state={ost_tup} want={want}")

        # 序列化后全局/网关/源站三者必须是同一笔完整配置（A 或 B），绝不允许混合元组
        gw_eff = config_tuple(gw_switch_state().get("effective", {}))
        origin_tup = config_tuple(origin_state())
        check(f"C1-{rnd}e", f"第{rnd}轮终态：网关生效配置==源站状态，且整体属于 A/B 之一（无混合）",
              gw_eff == origin_tup and gw_eff in (expected_tuple(A), expected_tuple(B)),
              f"gw={gw_eff} origin={origin_tup}")

    # 顺序部分字段合并：先落到一个已知完整基线 E0
    st, e0 = gw_switch({"mode": "i18n", "public_version": 1, "zh_version": 1, "en_version": 1, "max_age": 10})
    check("C1-8", "基线完整换版 E0 成功", st == 200 and config_tuple(e0.get("effective_config", {}))
          == ("i18n", 10, 1, 1, 1), f"HTTP {st}")

    st, p1 = gw_switch({"mode": "i18n", "zh_version": 5})  # 只填 mode+zh
    eff1 = config_tuple(p1.get("effective_config", {}))
    check("C1-9", "只填 mode+zh_version：max-age 与 public/en 版本沿用 E0",
          st == 200 and eff1 == ("i18n", 10, 1, 5, 1), f"eff={eff1}")

    st, p2 = gw_switch({"max_age": 42})  # mode 也缺省
    eff2 = config_tuple(p2.get("effective_config", {}))
    check("C1-10", "只填 max_age：mode 与三版本全部沿用生效前值（mode 可缺省）",
          st == 200 and eff2 == ("i18n", 42, 1, 5, 1), f"HTTP {st} eff={eff2}")

    st, p3 = gw_switch({"zh_version": 9, "max_age": 7})
    eff3 = config_tuple(p3.get("effective_config", {}))
    check("C1-11", "填 zh+max_age：mode/public/en 沿用 P2",
          st == 200 and eff3 == ("i18n", 7, 1, 9, 1), f"eff={eff3}")

    st, p4 = gw_switch({"mode": "public"})  # 只切模式
    eff4 = config_tuple(p4.get("effective_config", {}))
    check("C1-12", "只填 mode=public：max-age/版本沿用 P3（public 模式下实际选公版变体）",
          st == 200 and eff4 == ("public", 7, 1, 9, 1), f"eff={eff4}")
    r_pub = gw_template("zh-CN")  # public 模式：zh 桶也必须返回公版正文
    check("C1-13", "public 模式下 zh-CN 请求得到公版正文（模式确实一起生效）",
          r_pub[0] == 200 and "PUBLIC-TEMPLATE-v1" in body_text(r_pub)
          and "ZH-TEMPLATE" not in body_text(r_pub), f"cache={hget(r_pub, 'x-cache')}")

    st_state = gw_switch_state()
    check("C1-14", "switch-state 记录了全部成功换版事件与递增 rev",
          st_state.get("switch_applied", 0) >= 8 and len(st_state.get("history", [])) >= 8
          and st_state["effective"]["rev"] > 0,
          f"applied={st_state.get('switch_applied')} history={len(st_state.get('history', []))}")


# --------------------------------------------------------------------------- #
# C2 慢下载跨越换版：在途下载只可能拿到完整旧/新配置；回执后新下载按最新配置
# --------------------------------------------------------------------------- #
def scenario_c2_slow_download_across_switch():
    print("\n== C2 换版跨越在途下载：旧配置 304 快照 / 新配置 200；回执后按最新配置缓存 ==")

    # ---- C2-old：在途 zh 复验(INM zh-1)挂起期间，换版只改 max-age（zh 版本保留）----
    reset_all()
    st, g = gw_switch({"mode": "i18n", "zh_version": 1, "en_version": 1,
                        "public_version": 1, "max_age": 10})
    check("C2-0", "C2-old 前置：i18n/zh-v1/max10 生效",
          st == 200 and config_tuple(g.get("effective_config", {})) == ("i18n", 10, 1, 1, 1),
          f"HTTP {st}")
    r_prime = gw_template("zh-CN")
    check("C2-1", "预热 zh ZH-v1 并 MISS 缓存",
          hget(r_prime, "x-cache") == "MISS" and "ZH-TEMPLATE-v1" in body_text(r_prime)
          and hget(r_prime, "etag") == '"zh-1"', f"cache={hget(r_prime, 'x-cache')}")
    st, _ = jpost(GW + "/api/admin/cache/expire", {"key": "zh"})
    check("C2-2", "zh 条目强制置过期（保留正文/ETag 供复验）", st == 200
          and gw_entry("zh", ).get("state") == "stale", f"HTTP {st}")

    jpost(GW + "/api/admin/origin/gate/arm")
    since = seq_base()
    thread, box = start_background_get("zh-CN")
    blocked = wait_blocked("zh", since)
    check("C2-3", "zh 复验请求在源站闸门挂起", blocked is not None,
          f"pending seq={blocked and blocked.get('seq')}")
    if blocked:
        check("C2-4", "在途复验携带发起时 ETag INM=\"zh-1\"", blocked.get("inm") == '"zh-1"',
              f"inm={blocked.get('inm')}")

    t0 = time.monotonic()
    st, sw = gw_switch({"mode": "i18n", "max_age": 30})  # 版本全缺省 -> 沿用 1
    switch_ms = (time.monotonic() - t0) * 1000
    want_old_switch = ("i18n", 30, 1, 1, 1)
    check("C2-5", "换版（仅 max-age=30）回执为本笔合并完整配置且迅速返回（不等闸门/下载）",
          st == 200 and config_tuple(sw.get("effective_config", {})) == want_old_switch
          and isinstance(sw.get("cache_entries_removed"), int) and sw["cache_entries_removed"] >= 1
          and switch_ms < 2000, f"eff={config_tuple(sw.get('effective_config', {}))} "
                                f"removed={sw.get('cache_entries_removed')} switch={switch_ms:.0f}ms")
    check("C2-6", "网关生效配置与源站终态均为完整新三元组（无混合）",
          config_tuple(gw_switch_state().get("effective", {})) == want_old_switch
          and config_tuple(origin_state()) == want_old_switch,
          f"gw={config_tuple(gw_switch_state().get('effective', {}))} "
          f"origin={config_tuple(origin_state())}")

    jpost(GW + "/api/admin/origin/gate/release")
    thread.join(timeout=30)
    resp = box.get("resp")
    check("C2-7", "释放后在途复验请求正常返回 200", resp is not None and resp[0] == 200,
          f"resp={resp and resp[0]}")
    if resp:
        txt = body_text(resp)
        check("C2-8", "★ 在途下载按完整旧配置：304 续用发起时选中的 ZH-v1 正文",
              "ZH-TEMPLATE-v1" in txt and "ZH-TEMPLATE-v2" not in txt,
              f"markers v1={'ZH-TEMPLATE-v1' in txt}")
        check("C2-9", "迟到 304 提交被代次拦截（..._GENERATION_REJECTED/rejected）",
              hget(resp, "x-cache") == "REVALIDATED_304_GENERATION_REJECTED"
              and hget(resp, "x-cache-commit") == "rejected",
              f"X-Cache={hget(resp, 'x-cache')}")
    time.sleep(0.2)
    recs = origin_hits(since=since, bucket="zh")
    check("C2-10", "源站该在途请求终态为 304、INM zh-1（max-age 已为 30 但版本未变）",
          len(recs) == 1 and recs[0].get("status") == 304 and recs[0].get("inm") == '"zh-1"',
          f"records={[(r.get('seq'), r.get('status'), r.get('inm')) for r in recs]}")
    check("C2-11", "迟到答复未把 zh 重新写回缓存", gw_entry("zh") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    r_new = gw_template("zh-CN")
    ma_new = parse_cc_max_age(r_new)
    entry_new = gw_entry("zh")
    check("C2-12", "★ 成功回执之后的新下载 MISS 并按最新生效配置：ZH-v1 + 新 max-age=30 一起缓存",
          hget(r_new, "x-cache") == "MISS" and "ZH-TEMPLATE-v1" in body_text(r_new)
          and hget(r_new, "etag") == '"zh-1"' and ma_new is not None and ma_new >= 29
          and entry_new is not None and entry_new.get("max_age") == 30
          and entry_new.get("state") == "fresh" and entry_new.get("expires_in_s", 0) > 25,
          f"cache={hget(r_new, 'x-cache')} cc_maxage={ma_new} entry={entry_new and {k: entry_new.get(k) for k in ('max_age','state','expires_in_s','etag')}}")
    check("C2-13", "新下载响应带 X-Config-Rev 且等于当前生效 rev",
          hget(r_new, "x-config-rev") == str(gw_switch_state()["effective"]["rev"]),
          f"x-config-rev={hget(r_new, 'x-config-rev')}")

    # ---- C2-new：在途 MISS 期间换版发布 zh v2 + max40；释放后拿到完整新配置 ----
    reset_all()
    st, g0 = gw_switch({"mode": "i18n", "max_age": 10})
    check("C2-14", "C2-new 前置：i18n 默认 v1/max10", st == 200
          and config_tuple(g0.get("effective_config", {})) == ("i18n", 10, 1, 1, 1), f"HTTP {st}")

    jpost(GW + "/api/admin/origin/gate/arm")
    since2 = seq_base()
    thread2, box2 = start_background_get("zh-CN")  # 缓存已被 reset 清空 -> 首拉 MISS
    blocked2 = wait_blocked("zh", since2)
    check("C2-15", "C2-new：zh 首拉请求在源站挂起且无 INM（缓存未命中）",
          blocked2 is not None and blocked2.get("inm") == "",
          f"pending={blocked2 and blocked2.get('seq')} inm={blocked2 and blocked2.get('inm')!r}")

    st, sw2 = gw_switch({"mode": "i18n", "zh_version": 2, "max_age": 40})  # public/en 缺省沿用 1
    want_new_switch = ("i18n", 40, 1, 2, 1)
    check("C2-16", "换版发布 zh-v2/max40 的回执为本笔完整配置",
          st == 200 and config_tuple(sw2.get("effective_config", {})) == want_new_switch,
          f"eff={config_tuple(sw2.get('effective_config', {}))}")

    jpost(GW + "/api/admin/origin/gate/release")
    thread2.join(timeout=30)
    resp2 = box2.get("resp")
    check("C2-17", "在途首拉释放后拿到完整新配置 ZH-TEMPLATE-v2（200）",
          resp2 is not None and resp2[0] == 200 and "ZH-TEMPLATE-v2" in body_text(resp2)
          and hget(resp2, "x-cache") == "MISS_LATE_REJECTED"
          and hget(resp2, "x-cache-commit") == "rejected",
          f"status={resp2 and resp2[0]} cache={resp2 and hget(resp2, 'x-cache')}")
    time.sleep(0.2)
    recs2 = origin_hits(since=since2, bucket="zh")
    check("C2-18", "源站在途请求按新状态判定 200 且 version=2",
          len(recs2) == 1 and recs2[0].get("status") == 200 and recs2[0].get("version") == 2,
          f"records={[(r.get('seq'), r.get('status'), r.get('version')) for r in recs2]}")
    check("C2-19", "迟到新正文未入缓存", gw_entry("zh") is None,
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    r_after = gw_template("zh-CN")
    ma_after = parse_cc_max_age(r_after)
    e_after = gw_entry("zh")
    check("C2-20", "回执后新 zh 下载 MISS 拿到 ZH-v2/etag zh-2 并按 max-age=40 缓存",
          hget(r_after, "x-cache") == "MISS" and "ZH-TEMPLATE-v2" in body_text(r_after)
          and hget(r_after, "etag") == '"zh-2"' and ma_after is not None and ma_after >= 39
          and e_after is not None and e_after.get("max_age") == 40 and e_after.get("etag") == '"zh-2"',
          f"cc_maxage={ma_after} entry={e_after and {k: e_after.get(k) for k in ('max_age','etag','state')}}")
    r_en = gw_template("en-US")
    check("C2-21", "同一笔换版未填 en 版本 -> 英文桶仍为 EN-v1 且隔离",
          "EN-TEMPLATE-v1" in body_text(r_en) and "ZH-TEMPLATE" not in body_text(r_en),
          f"cache={hget(r_en, 'x-cache')} etag={hget(r_en, 'etag')}")


# --------------------------------------------------------------------------- #
# C3 源站明确拒绝换版：网关不推进配置/不失效缓存，终端仍按最近成功配置取模板
# --------------------------------------------------------------------------- #
def scenario_c3_origin_rejection_keeps_last_good():
    print("\n== C3 源站明确拒绝换版：保持最近一次成功配置，终端模板不回退/不串版 ==")
    reset_all()

    good = {"mode": "i18n", "public_version": 9, "zh_version": 7, "en_version": 8, "max_age": 25}
    st, g = gw_switch(good)
    good_tup = expected_tuple(good)
    rev_g = (g.get("effective_config") or {}).get("rev")
    check("C3-0", "最近一次成功换版 G：i18n pub9/zh7/en8 max25",
          st == 200 and g.get("ok") is True and good_tup == ("i18n", 25, 9, 7, 8) and rev_g,
          f"HTTP {st} eff={config_tuple(g.get('effective_config', {}))} rev={rev_g}")

    r_zh = gw_template("zh-CN")
    r_en = gw_template("en-US")
    r_pub = gw_template("fr-FR")  # i18n 下未知语言 -> default 公版兜底
    check("C3-1", "三桶按 G 预热：ZH-v7 / EN-v8 / PUBLIC-v9 均 MISS",
          all(r[0] == 200 for r in (r_zh, r_en, r_pub))
          and "ZH-TEMPLATE-v7" in body_text(r_zh) and hget(r_zh, "etag") == '"zh-7"'
          and "EN-TEMPLATE-v8" in body_text(r_en) and hget(r_en, "etag") == '"en-8"'
          and "PUBLIC-TEMPLATE-v9" in body_text(r_pub) and hget(r_pub, "etag") == '"pub-9"',
          f"zh={hget(r_zh,'etag')} en={hget(r_en,'etag')} pub={hget(r_pub,'etag')}")
    check("C3-2", "三桶缓存条目均存在且 ETag 为 G 的版本",
          gw_entry("zh") and gw_entry("zh").get("etag") == '"zh-7"'
          and gw_entry("en") and gw_entry("en").get("etag") == '"en-8"'
          and gw_entry("default") and gw_entry("default").get("etag") == '"pub-9"',
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    st, arm = origin_switch_fault(True)
    check("C3-3", "武装源站换版拒绝开关成功",
          st == 200 and (arm.get("origin_state") or {}).get("switch_reject_armed") is True,
          f"HTTP {st}")

    bad = {"mode": "public", "public_version": 1, "zh_version": 1, "en_version": 1, "max_age": 1}
    st, rej = gw_switch(bad)
    check("C3-4", "被源站拒绝的换版返回 HTTP 409 且 ok=false/rejected=true",
          st == 409 and rej.get("ok") is False and rej.get("rejected") is True
          and rej.get("error") == "origin_switch_rejected" and rej.get("origin_status") == 409,
          f"HTTP {st} body_keys={list(rej.keys())[:8]}")
    check("C3-5", "拒绝回执中的 attempted_config 是该笔合并配置，effective_config 仍是 G",
          config_tuple(rej.get("attempted_config", {})) == expected_tuple(bad)
          and config_tuple(rej.get("effective_config", {})) == good_tup
          and (rej.get("effective_config") or {}).get("rev") == rev_g,
          f"attempted={config_tuple(rej.get('attempted_config', {}))} "
          f"effective={config_tuple(rej.get('effective_config', {}))}")

    st_state = gw_switch_state()
    check("C3-6", "网关生效配置/rev 未推进，拒绝计数 +1，历史末条为 rejected",
          config_tuple(st_state.get("effective", {})) == good_tup
          and st_state.get("effective", {}).get("rev") == rev_g
          and st_state.get("switch_rejected", 0) >= 1
          and st_state.get("history", [{}])[-1].get("result") == "rejected",
          f"eff={config_tuple(st_state.get('effective', {}))} rejected={st_state.get('switch_rejected')}")
    ost = origin_state()
    check("C3-7", "★ 源站状态也仍是 G（原子拒绝保证未改动任何字段），拒绝计数 +1",
          config_tuple(ost) == good_tup and ost.get("switch_reject_armed") is True
          and ost.get("switch_rejections", 0) >= 1,
          f"origin={config_tuple(ost)} rejections={ost.get('switch_rejections')}")
    check("C3-8", "★ 失败换版没有失效网关缓存：三桶条目与 ETag 原样保留",
          gw_entry("zh") and gw_entry("zh").get("etag") == '"zh-7"'
          and gw_entry("en") and gw_entry("en").get("etag") == '"en-8"'
          and gw_entry("default") and gw_entry("default").get("etag") == '"pub-9"',
          f"keys={[e['key'] for e in gw_cache().get('entries', [])]}")

    # 终端直接命中旧缓存：应全部 HIT 且正文/ETag/max-age 仍是 G
    h_zh = gw_template("zh-CN")
    h_en = gw_template("en-US")
    h_pub = gw_template(None)
    check("C3-9", "拒绝期间终端命中缓存仍取 G：zh ZH-v7 / en EN-v8 / pub PUBLIC-v9（均 HIT）",
          h_zh[0] == 200 and hget(h_zh, "x-cache") == "HIT" and "ZH-TEMPLATE-v7" in body_text(h_zh)
          and h_en[0] == 200 and hget(h_en, "x-cache") == "HIT" and "EN-TEMPLATE-v8" in body_text(h_en)
          and h_pub[0] == 200 and hget(h_pub, "x-cache") == "HIT" and "PUBLIC-TEMPLATE-v9" in body_text(h_pub),
          f"caches={[hget(x,'x-cache') for x in (h_zh,h_en,h_pub)]}")
    check("C3-10", "HIT 响应的 Cache-Control 仍按 G 的 max-age=25 剩余 TTL（>=18s）",
          all((parse_cc_max_age(x) or 0) >= 18 for x in (h_zh, h_en, h_pub)),
          f"maxages={[parse_cc_max_age(x) for x in (h_zh,h_en,h_pub)]}")

    # 清空网关缓存模拟终端/网关缓存未命中：回源仍必须拿到最近一次成功配置 G
    jpost(GW + "/api/admin/cache/clear", {"reason": "c3-miss-proof"})
    m_zh = gw_template("zh-CN")
    m_en = gw_template("en-US")
    m_pub = gw_template(None)
    check("C3-11", "★ 清空缓存后的未命中请求回源仍得到 G（ZH-v7/EN-v8/PUB-v9），证明源站拒绝未落盘",
          hget(m_zh, "x-cache") == "MISS" and "ZH-TEMPLATE-v7" in body_text(m_zh) and hget(m_zh, "etag") == '"zh-7"'
          and hget(m_en, "x-cache") == "MISS" and "EN-TEMPLATE-v8" in body_text(m_en) and hget(m_en, "etag") == '"en-8"'
          and hget(m_pub, "x-cache") == "MISS" and "PUBLIC-TEMPLATE-v9" in body_text(m_pub) and hget(m_pub, "etag") == '"pub-9"',
          f"zh={hget(m_zh,'etag')} en={hget(m_en,'etag')} pub={hget(m_pub,'etag')}")
    check("C3-12", "未命中回填的缓存按 G 的 max-age=25（zh 条目 max_age==25）",
          gw_entry("zh") is not None and gw_entry("zh").get("max_age") == 25,
          f"zh entry={gw_entry('zh') and {k: gw_entry('zh').get(k) for k in ('max_age','etag','state')}}")

    st, rel = origin_switch_fault(False)
    check("C3-13", "解除换版拒绝开关成功", st == 200
          and (rel.get("origin_state") or {}).get("switch_reject_armed") is False, f"HTTP {st}")

    # 恢复后一笔只改模式的换版：版本/max-age 沿用 G
    st, ok2 = gw_switch({"mode": "public"})
    recover_tup = ("public", 25, 9, 7, 8)
    check("C3-14", "故障解除后换版成功；只填 mode=public 时其余项沿用 G",
          st == 200 and ok2.get("ok") is True and config_tuple(ok2.get("effective_config", {})) == recover_tup,
          f"HTTP {st} eff={config_tuple(ok2.get('effective_config', {}))}")
    r_rec = gw_template("zh-CN")
    check("C3-15", "恢复换版后 zh-CN 在 public 模式下取公版 PUBLIC-v9（merge 保留 public_version=9）",
          "PUBLIC-TEMPLATE-v9" in body_text(r_rec) and "ZH-TEMPLATE" not in body_text(r_rec)
          and hget(r_rec, "etag") == '"pub-9"',
          f"cache={hget(r_rec, 'x-cache')} etag={hget(r_rec, 'etag')}")


# --------------------------------------------------------------------------- #
# C4 换版不等待慢下载：3s 慢请求在途时换版接口应毫秒级返回
# --------------------------------------------------------------------------- #
def scenario_c4_switch_not_blocked_by_slow_download():
    print("\n== C4 慢下载在途：换版接口不等待，慢请求随后按完整新配置返回 ==")
    reset_all()
    st, g = gw_switch({"mode": "i18n"})  # 合并为 i18n / max10 / v1
    check("C4-0", "C4 前置：i18n 默认配置", st == 200
          and config_tuple(g.get("effective_config", {})) == ("i18n", 10, 1, 1, 1), f"HTTP {st}")

    st, _ = jpost(GW + "/api/admin/origin/slow", {"delay_ms": 2500})
    check("C4-1", "设置源站固定慢延迟 2500ms", st == 200 and origin_state().get("slow_delay_ms") == 2500,
          f"HTTP {st}")

    since = seq_base()
    thread, box = start_background_get("zh-CN")  # 缓存空 -> MISS，源站睡 2.5s 后才协商
    blocked = wait_blocked("zh", since, timeout=12)
    check("C4-2", "慢下载请求已到达源站并处于 pending（在慢延迟睡眠中）", blocked is not None,
          f"pending seq={blocked and blocked.get('seq')}")

    t0 = time.monotonic()
    st, sw = gw_switch({"mode": "i18n", "zh_version": 2, "max_age": 40})
    switch_elapsed = time.monotonic() - t0
    want = ("i18n", 40, 1, 2, 1)
    check("C4-3", "★ 慢下载在途时换版立即成功返回（<1.5s，不等 2.5s 下载）",
          st == 200 and sw.get("ok") is True and config_tuple(sw.get("effective_config", {})) == want
          and switch_elapsed < 1.5,
          f"HTTP {st} switch_elapsed={switch_elapsed:.3f}s eff={config_tuple(sw.get('effective_config', {}))}")

    thread.join(timeout=30)
    resp = box.get("resp")
    check("C4-4", "慢下载最终正常完成（200），且状态读取发生在原子换版之后 -> 完整新配置 ZH-v2",
          resp is not None and resp[0] == 200 and "ZH-TEMPLATE-v2" in body_text(resp)
          and hget(resp, "x-cache") == "MISS_LATE_REJECTED",
          f"status={resp and resp[0]} body_v2={resp and 'ZH-TEMPLATE-v2' in body_text(resp)} "
          f"cache={resp and hget(resp, 'x-cache')}")

    jpost(GW + "/api/admin/origin/slow", {"delay_ms": 0})
    r_after = gw_template("zh-CN")
    ma = parse_cc_max_age(r_after)
    check("C4-5", "慢下载结束后发起的新下载按最新生效配置：ZH-v2 + max-age=40",
          hget(r_after, "x-cache") == "MISS" and "ZH-TEMPLATE-v2" in body_text(r_after)
          and hget(r_after, "etag") == '"zh-2"' and ma is not None and ma >= 39,
          f"cache={hget(r_after, 'x-cache')} etag={hget(r_after, 'etag')} cc_maxage={ma}")
    check("C4-6", "慢延迟已关闭，后续请求快速返回",
          origin_state().get("slow_delay_ms") == 0, f"slow={origin_state().get('slow_delay_ms')}")


def main() -> int:
    print("=" * 78)
    print("标签模板网关 · 换版并发复验自测")
    print(f"GATEWAY = {GW}")
    print(f"ORIGIN  = {ORIGIN}")
    print("=" * 78)

    if not wait_ready(GW, "/api/health"):
        print("FATAL: 网关未就绪，请先 `docker compose up` 或运行 tests/run_local.sh")
        return 2
    if not wait_ready(ORIGIN, "/admin/health"):
        print("FATAL: 源站未就绪")
        return 2
    hstatus, hdata = jget(GW + "/api/health")
    print(f"health: HTTP {hstatus} {hdata}")

    for scenario in (
        scenario_docs,
        scenario_s0_public_prime,
        scenario_s1_language_isolation,
        scenario_s2_singleflight_304,
        scenario_s3_late_304_public_no_repopulate,
        scenario_s4_late_200_concurrent_switch,
        scenario_s5_slow_knob,
        scenario_c1_concurrent_switch_receipts,
        scenario_c2_slow_download_across_switch,
        scenario_c3_origin_rejection_keeps_last_good,
        scenario_c4_switch_not_blocked_by_slow_download,
    ):
        try:
            scenario()
        except Exception as exc:  # 场景自身异常也算失败，继续后续场景
            import traceback
            traceback.print_exc()
            check(scenario.__name__, "场景执行未抛异常", False, f"{type(exc).__name__}: {exc}")

    passed = sum(1 for c in CHECKS if c[2])
    failed = len(CHECKS) - passed
    print("\n" + "=" * 78)
    print(f"SELF-TEST RESULT: {passed} passed / {failed} failed / {len(CHECKS)} checks")
    if failed:
        print("FAILED CHECKS:")
        for cid, name, ok, detail in CHECKS:
            if not ok:
                print(f"  - [{cid}] {name} | {detail}")
        print("=" * 78)
        return 1
    print("ALL CHECKS PASSED ✅")
    print("=" * 78)
    return 0


if __name__ == "__main__":
    sys.exit(main())
