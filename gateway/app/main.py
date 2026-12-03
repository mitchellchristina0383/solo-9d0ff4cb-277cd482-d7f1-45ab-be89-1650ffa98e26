"""库房打印终端 —— 标签模板下载网关（FastAPI）。

面向打印终端的唯一业务入口：
    GET /api/templates/inbound-label  （按 Accept-Language 取模板，内部带缓存/复验/单飞）

面向演练与自测的运维接口（在 Swagger /docs 中按标签分组，可直接 Try it out）：
    POST /api/admin/switch-mode            换版：模式+版本+max-age 合并为一笔原子配置（串行化、回执专属快照、拒绝不推进）
    GET  /api/admin/switch-state           网关当前生效配置(rev)与逐笔换版历史
    POST /api/admin/origin/switch-reject/arm|release  源站换版显式拒绝故障注入
    POST /api/admin/publish                发布某语言新版本（ETag 变化，温和过期对应分桶）
    GET  /api/admin/cache                  查看缓存条目/状态/代次/计数
    POST /api/admin/cache/expire|clear     手动置过期 / 清空
    POST /api/admin/origin/slow|config     模拟源站慢回包 / 调整 max-age
    POST /api/admin/origin/gate/arm|release  确定性并发闸门
    GET  /api/admin/origin/status|requests  源站状态与请求日志
    POST /api/admin/reset                  一键重置源站+网关缓存+生效配置

换版原子性与回执隔离见 app/switch_state.py；缓存正确性见 app/cache.py；
并发自测见 tests/concurrency_check.py（含 C1–C4 换版交错/慢下载/拒绝场景）。
"""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal
import time

from fastapi import FastAPI, Header, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel, Field

from . import config
from .cache import CacheStore
from .lang import normalize_language
from .origin_client import OriginClient, OriginUpstreamError
from .switch_state import SwitchManager, initial_config

_CONSOLE_HTML = Path(__file__).with_name("console.html").read_text(encoding="utf-8")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.origin = OriginClient(config.ORIGIN_BASE_URL, config.ORIGIN_READ_TIMEOUT_S)
    app.state.cache = CacheStore(config.GATEWAY_DEFAULT_MAX_AGE)
    # 换版生效配置管理器：初始值与源站初始态一致；启动后尽力用源站 /admin/state 对齐。
    app.state.switch_manager = SwitchManager(initial_config(config.GATEWAY_DEFAULT_MAX_AGE))
    await app.state.origin.startup()
    try:
        status, origin_state = await app.state.origin.admin_get("/admin/state")
        if status == 200 and isinstance(origin_state, dict):
            app.state.switch_manager.adopt_origin_state(origin_state, source="startup-sync")
    except OriginUpstreamError:
        # 源站暂不可达时保留引导默认值；后续换版/重置会重新对齐。
        pass
    yield
    await app.state.origin.shutdown()


app = FastAPI(
    title="入库标签模板网关 Label Gateway",
    version="1.0.0",
    description=(
        "库房打印终端经本网关下载入库标签模板。\n\n"
        "**核心行为**\n"
        "- 同一模板地址 `/api/templates/inbound-label` 按 `Accept-Language` 提供公版/中文/英文；\n"
        "- 遵守源站 `Vary: Accept-Language` 与 `Cache-Control: max-age`，过期用 `ETag` 做条件复验；\n"
        "- 同一语言桶的并发复验单飞，源站只收到一次请求；\n"
        "- 304 只续用发起复验时选中的正文；换版后的迟到答复因缓存代次失效被拒绝回写；\n"
        "- 语言桶 `zh / en / default` 相互隔离，公版不会被迟到复验重新灌入；\n"
        "- **`/api/admin/switch-mode` 把模式、模板版本、max-age 合并成一笔原子配置**："
        "未填项沿用生效前值，并发换版串行化、每笔回执只携带本笔生效快照；"
        "源站明确拒绝时生效配置与缓存保持上一成功态，换版不等待慢下载。\n\n"
        "在本页（/docs）可直接：**取模板**（模板接口的 Accept-Language 头参数）、"
        "**换版**（switch-mode / publish，含 max-age 与版本号）、"
        "**模拟源站慢回包/换版拒绝**（slow / gate / switch-reject）。"
    ),
    lifespan=lifespan,
    openapi_tags=[
        {"name": "模板下发", "description": "打印终端调用的模板下载接口"},
        {"name": "换版", "description": "公版/中英文分版切换与新版本发布"},
        {"name": "缓存观测", "description": "查看、置过期、清空网关缓存"},
        {"name": "源站模拟", "description": "慢回包延迟、确定性闸门、max-age 调整"},
        {"name": "源站观测", "description": "源站状态与请求日志"},
        {"name": "系统", "description": "健康检查与控制台"},
    ],
)


@app.exception_handler(OriginUpstreamError)
async def origin_upstream_handler(request: Request, exc: OriginUpstreamError) -> JSONResponse:
    return JSONResponse(status_code=502, content={"detail": f"源站调用失败: {exc}"})


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #
class SwitchModeRequest(BaseModel):
    mode: Literal["public", "i18n"] | None = Field(
        default=None,
        description="public=源站只提供公版；i18n=按 Accept-Language 区分 zh/en（公版仍作兜底）。"
        "留空则沿用当前生效模式。模式/版本/max-age 合并后作为一笔原子换版一起生效。",
    )
    public_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时把公版发布到指定版本；留空沿用当前版本")
    zh_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时发布中文版本号；留空沿用当前版本")
    en_version: int | None = Field(default=None, ge=1, le=9999, description="可选：同时发布英文版本号；留空沿用当前版本")
    max_age: int | None = Field(default=None, ge=0, le=86400, description="可选：模板 Cache-Control max-age 秒数；留空沿用当前值")


class PublishRequest(BaseModel):
    variant: Literal["public", "zh", "en"] = Field(..., description="要发布的变体")
    version: int | None = Field(default=None, ge=1, le=9999, description="指定版本号；缺省 +1")


class ExpireRequest(BaseModel):
    key: str = Field(
        default="all",
        description="要强制置过期的语言桶：zh / en / default / all；"
        "也接受别名 public|pub（=default 公版）、zh-CN、en-US 等 Accept-Language 写法",
    )


class ClearRequest(BaseModel):
    reason: str = Field(default="admin-clear", description="失效原因（仅记录用途）")


class SlowRequest(BaseModel):
    delay_ms: int = Field(ge=0, le=60000, description="源站每个模板请求的固定延迟毫秒，0=关闭")


class ConfigRequest(BaseModel):
    max_age: int | None = Field(default=None, ge=0, le=86400)
    delay_ms: int | None = Field(default=None, ge=0, le=60000)


# --------------------------------------------------------------------------- #
# 系统 / 控制台
# --------------------------------------------------------------------------- #
@app.get("/", tags=["系统"], summary="中文运维控制台（图形化操作入口）", response_class=HTMLResponse)
async def console() -> HTMLResponse:
    return HTMLResponse(_CONSOLE_HTML)


@app.get("/api/health", tags=["系统"], summary="网关健康检查（含源站连通性）")
async def health(request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    origin_ok = False
    try:
        status, _ = await origin.admin_get("/admin/health")
        origin_ok = status == 200
    except OriginUpstreamError:
        origin_ok = False
    return {
        "status": "ok" if origin_ok else "degraded",
        "gateway": "ok",
        "origin_reachable": origin_ok,
        "origin_base_url": config.ORIGIN_BASE_URL,
        "single_worker_singleflight": True,
    }


# --------------------------------------------------------------------------- #
# 核心业务：取模板
# --------------------------------------------------------------------------- #
@app.get(
    "/api/templates/inbound-label",
    tags=["模板下发"],
    summary="下载入库标签模板（按 Accept-Language 分桶缓存 + ETag 单飞复验）",
    operation_id="getInboundLabel",
)
async def get_inbound_label(
    request: Request,
    accept_language: str | None = Header(
        default=None,
        alias="Accept-Language",
        description=(
            "语言偏好。示例：`zh-CN` 取中文模板、`en-US` 取英文模板；"
            "留空或其它值取公版兜底。缓存按归一化桶 zh/en/default 隔离。"
        ),
        examples={
            "中文 zh-CN": {"value": "zh-CN"},
            "英文 en-US": {"value": "en-US"},
            "繁体 zh-TW": {"value": "zh-TW"},
            "不带该头(公版)": {"value": ""},
        },
    ),
) -> Response:
    cache: CacheStore = request.app.state.cache
    origin: OriginClient = request.app.state.origin
    manager: SwitchManager = request.app.state.switch_manager
    key = normalize_language(accept_language)

    async def fetch_origin(lang_header: str | None, if_none_match: str | None):
        return await origin.get_template(lang_header, if_none_match)

    result = await cache.get_template(key, accept_language, fetch_origin)

    fresh_ttl = max(0, int(result.expires_at - time.time()) + (1 if result.expires_at > 0 else 0))
    headers = {
        "Content-Type": result.content_type,
        "X-Cache": result.cache_status,
        "X-Cache-Commit": result.commit,
        "X-Cache-Key": result.key,
        "X-Cache-Generation": str(result.generation),
        # 响应构造瞬间网关认定的最新换版配置代次（换版成功后所有旧条目已被代次失效摘除）
        "X-Config-Rev": str(manager.current.rev),
        "Vary": "Accept-Language",
        "Cache-Control": f"public, max-age={fresh_ttl}",
    }
    if result.etag:
        headers["ETag"] = result.etag
    if result.origin_request_id:
        headers["X-Origin-Request-Id"] = result.origin_request_id
    return Response(content=result.body, headers=headers)


# --------------------------------------------------------------------------- #
# 换版
# --------------------------------------------------------------------------- #
@app.post(
    "/api/admin/switch-mode",
    tags=["换版"],
    summary="换版：模式/模板版本/max-age 合并后原子生效；回执返回本笔生效配置；源站拒绝则保持上一成功配置",
)
async def switch_mode(body: SwitchModeRequest, request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache
    manager: SwitchManager = request.app.state.switch_manager

    # 所有换版在 SwitchManager 的同一把锁内串行：
    #   合并缺省项（沿用生效前值）→ 源站原子 /admin/switch 一起生效
    #   → 成功才提交 effective_config 并失效缓存代次；拒绝则两者都不动。
    result = await manager.apply_switch(
        mode=body.mode,
        max_age=body.max_age,
        public_version=body.public_version,
        zh_version=body.zh_version,
        en_version=body.en_version,
        origin=origin,
        cache=cache,
        reason_tag="switch-mode",
    )
    if not result.get("ok"):
        # 源站明确拒绝：返回 409 与“最近一次成功配置”，便于调用方/终端侧核对。
        # （端点声明 -> dict；FastAPI 对直接返回的 Response 实例原样透传。）
        return JSONResponse(status_code=409, content=result)
    return result


@app.get("/api/admin/switch-state", tags=["换版"], summary="查看网关当前生效换版配置（模式/版本/max-age/rev）与逐笔换版历史")
async def switch_state(request: Request) -> dict[str, Any]:
    return request.app.state.switch_manager.snapshot()


@app.post("/api/admin/origin/switch-reject/arm", tags=["源站模拟"], summary="武装源站换版拒绝开关：下一笔 /admin/switch 被源站 409 拒绝且不改状态")
async def switch_reject_arm(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/switch/reject-arm")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/switch-reject/release", tags=["源站模拟"], summary="解除源站换版拒绝开关")
async def switch_reject_release(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/switch/reject-release")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/publish", tags=["换版"], summary="发布单个语言变体新版本（ETag 更新，对应缓存桶温和置过期）")
async def publish(body: PublishRequest, request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache
    manager: SwitchManager = request.app.state.switch_manager
    status, origin_state = await origin.admin_post(
        "/admin/publish", {"variant": body.variant, "version": body.version}
    )
    if status >= 400:
        raise OriginUpstreamError(f"源站发布失败: {origin_state}")
    # 发布也会改变换版三元组中的模板版本：对齐生效配置，后续 switch 缺省该版本时不会回退。
    if isinstance(origin_state, dict):
        manager.adopt_origin_state(origin_state, source=f"publish:{body.variant}")
    key = {"public": "default", "zh": "zh", "en": "en"}[body.variant]
    expired = cache.expire(key)
    return {
        "ok": True,
        "action": "publish",
        "variant": body.variant,
        "cache_key": key,
        "cache_entry_was_present": expired,
        "origin_state": origin_state,
        "effective_config": manager.current.to_dict(),
        "cache": cache.snapshot(),
    }


# --------------------------------------------------------------------------- #
# 缓存观测
# --------------------------------------------------------------------------- #
@app.get("/api/admin/cache", tags=["缓存观测"], summary="查看网关缓存：语言桶状态/ETag/代次/等待者/计数")
async def get_cache(request: Request) -> dict[str, Any]:
    return request.app.state.cache.snapshot()


@app.post("/api/admin/cache/expire", tags=["缓存观测"], summary="把指定语言桶（或全部）强制置为过期，下次请求触发 ETag 复验")
async def expire_cache(body: ExpireRequest, request: Request) -> dict[str, Any]:
    cache: CacheStore = request.app.state.cache
    if body.key.strip().lower() in ("all", "*"):
        keys = [e["key"] for e in cache.snapshot()["entries"]]
        for key in keys:
            cache.expire(key)
        return {"ok": True, "expired_keys": keys, "cache": cache.snapshot()}
    # 复用语言归一化：public/pub/缺省/未知 -> default；zh-CN -> zh；en-US -> en
    key = normalize_language(body.key)
    found = cache.expire(key)
    if not found:
        return JSONResponse(
            status_code=404,
            content={"detail": f"缓存中当前没有键 {key}（输入 {body.key!r}；可能尚未拉取，或已被换版失效摘除）"},
        )
    return {"ok": True, "requested_key": body.key, "cache_key": key, "expired_keys": [key], "cache": cache.snapshot()}


@app.post("/api/admin/cache/clear", tags=["缓存观测"], summary="清空网关缓存（在途复验的迟到提交也会被代次拦截）")
async def clear_cache(body: ClearRequest, request: Request) -> dict[str, Any]:
    removed = request.app.state.cache.clear(body.reason)
    return {"ok": True, "removed_entries": removed, "cache": request.app.state.cache.snapshot()}


# --------------------------------------------------------------------------- #
# 源站模拟（慢回包 / 闸门 / 配置）—— 全部透传源站
# --------------------------------------------------------------------------- #
@app.post("/api/admin/origin/slow", tags=["源站模拟"], summary="模拟源站慢回包：设置每个模板请求的固定延迟")
async def origin_slow(body: SlowRequest, request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/slow", {"delay_ms": body.delay_ms})
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/config", tags=["源站模拟"], summary="调整源站 max-age 与慢延迟")
async def origin_config(body: ConfigRequest, request: Request) -> dict[str, Any]:
    payload = {k: v for k, v in body.model_dump().items() if v is not None}
    status, data = await request.app.state.origin.admin_post("/admin/config", payload)
    # max-age 属于换版三元组：直接经此旋钮修改后，同步网关的生效配置，
    # 保证后续 switch-mode 未填 max-age 时沿用的是“生效前的真实值”。
    if status < 400 and isinstance(data, dict) and data.get("max_age") is not None:
        request.app.state.switch_manager.adopt_max_age(int(data["max_age"]))
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/gate/arm", tags=["源站模拟"], summary="武装慢回包闸门：后续模板请求在源站挂起（用于并发复验确定性测试）")
async def gate_arm(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/gate/arm")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/origin/gate/release", tags=["源站模拟"], summary="释放闸门，挂起的模板请求继续应答")
async def gate_release(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/gate/release")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.get("/api/admin/origin/status", tags=["源站观测"], summary="查看源站模式/版本/max-age/闸门/在途数/计数")
async def origin_status(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_get("/admin/state")
    return JSONResponse(status_code=status, content=data)


@app.get("/api/admin/origin/requests", tags=["源站观测"], summary="查看源站模板请求日志（含语言桶、INM、pending/304/200）")
async def origin_requests(request: Request, limit: int = 100) -> JSONResponse:
    status, data = await request.app.state.origin.admin_get(f"/admin/requests?limit={limit}")
    return JSONResponse(status_code=status, content=data)


@app.post("/api/admin/origin/requests/clear", tags=["源站观测"], summary="清空源站请求日志与计数")
async def origin_requests_clear(request: Request) -> dict[str, Any]:
    status, data = await request.app.state.origin.admin_post("/admin/requests/clear")
    return {"ok": status < 400, "origin_status": status, "origin_state": data}


@app.post("/api/admin/reset", tags=["系统"], summary="一键重置：源站回到公版 v1 初始态、闸门放行、延迟清零、解除换版拒绝，并清空网关缓存与生效配置")
async def reset_all(request: Request) -> dict[str, Any]:
    origin: OriginClient = request.app.state.origin
    cache: CacheStore = request.app.state.cache
    manager: SwitchManager = request.app.state.switch_manager
    # 与换版共用同一把串行锁，避免 reset 与并发 switch 互相穿插。
    async with manager.lock:
        status, origin_state = await origin.admin_post("/admin/reset")
        if status == 200 and isinstance(origin_state, dict):
            manager.adopt_origin_state(origin_state, source="reset")
        removed = cache.clear("reset")
        return {
            "ok": status < 400,
            "cache_entries_removed": removed,
            "origin_state": origin_state,
            "effective_config": manager.current.to_dict(),
            "cache": cache.snapshot(),
        }
