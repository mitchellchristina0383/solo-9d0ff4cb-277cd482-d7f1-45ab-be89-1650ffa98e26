"""换版生效配置的串行化管理 —— ``/api/admin/switch-mode`` 的正确性核心。

任务要求（见 README「本次修复：/api/admin/switch-mode 原子换版」一章）：

1. 每笔换版的 **模式 / 三个模板版本 / max-age 必须作为一个整体一起生效**；
2. 请求里**没填的项沿用该笔生效前的值**（即最近一次成功提交的 EffectiveConfig）；
3. **回执返回该笔换版实际生效时的配置**——即使两笔换版交错，每笔回执也只能
   携带它自己那笔合并/应用后的快照，绝不能回读全局最终状态而带上另一笔的配置；
4. 源站**明确拒绝**该笔原子换版（4xx/5xx 或网络失败）时，当前生效配置与网关
   缓存都保持不变，终端继续按**最近一次成功的配置**取模板；
5. 换版流程只 await 运维管理调用，**不等待任何模板慢下载**；模板读路径不获取
   本管理器的锁，因此慢下载不会阻塞换版。

实现要点
--------
- ``SwitchManager`` 用一把 ``asyncio.Lock`` 把“读取当前配置 → 合并缺省项 →
  调用源站原子 ``POST /admin/switch`` → 提交新配置 → 失效缓存代次”做成
  不可穿插的临界区（锁只串行化换版/重置等管理操作）。
- 每笔成功换版产生一个单调递增的 ``rev`` 与一份**专属回执快照**
  （``EffectiveConfig.to_dict()``），回执直接返回这份快照，而不是事后再
  ``GET /admin/state`` 的全局状态。
- 源站原子换版接口保证模式/max-age/版本在源站侧同一同步临界区落盘，
  模板请求永远不会读到“新 max-age + 旧中文版本”之类的混合配置。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from .origin_client import OriginUpstreamError

VARIANTS = ("public", "zh", "en")


@dataclass(frozen=True)
class EffectiveConfig:
    """某一时刻网关认定的、已在源站生效的完整换版配置。"""

    mode: str
    max_age: int
    versions: dict[str, int]
    rev: int = 0
    applied_at: float = 0.0
    source: str = "bootstrap"

    def to_dict(self) -> dict[str, Any]:
        return {
            "rev": self.rev,
            "mode": self.mode,
            "max_age": self.max_age,
            "versions": dict(self.versions),
            "applied_at": self.applied_at,
            "source": self.source,
        }


def initial_config(default_max_age: int = 10) -> EffectiveConfig:
    """与样例源站 ``OriginState`` 初始值一致的引导配置（public v1, max-age=env 默认）。"""
    return EffectiveConfig(
        mode="public",
        max_age=default_max_age,
        versions={"public": 1, "zh": 1, "en": 1},
        rev=0,
        applied_at=time.time(),
        source="bootstrap-default",
    )


class SwitchManager:
    """串行化换版、持有“最近一次成功配置”、记录每笔换版事件。"""

    def __init__(self, current: EffectiveConfig) -> None:
        self._lock = asyncio.Lock()
        self._current = current
        self._rev = current.rev
        self.history: list[dict[str, Any]] = []
        self.switch_attempts = 0
        self.switch_applied = 0
        self.switch_rejected = 0

    # ------------------------------------------------------------------ #
    # 观测
    # ------------------------------------------------------------------ #
    @property
    def current(self) -> EffectiveConfig:
        return self._current

    @property
    def lock(self) -> asyncio.Lock:
        return self._lock

    def snapshot(self) -> dict[str, Any]:
        return {
            "effective": self._current.to_dict(),
            "last_success": self._current.to_dict(),
            "switch_attempts": self.switch_attempts,
            "switch_applied": self.switch_applied,
            "switch_rejected": self.switch_rejected,
            "history": list(self.history[-20:]),
        }

    # ------------------------------------------------------------------ #
    # 与源站/重置等外部状态对齐（不经换版请求的配置变更）
    # ------------------------------------------------------------------ #
    def adopt_origin_state(self, state: dict[str, Any], source: str) -> EffectiveConfig:
        """用源站 ``/admin/state`` 快照对齐当前生效配置（启动同步 / reset）。"""
        versions = state.get("versions") or {}
        self._rev += 1
        self._current = EffectiveConfig(
            mode=str(state.get("mode", self._current.mode)),
            max_age=int(state.get("max_age", self._current.max_age)),
            versions={v: int(versions.get(v, self._current.versions[v])) for v in VARIANTS},
            rev=self._rev,
            applied_at=time.time(),
            source=source,
        )
        return self._current

    def adopt_max_age(self, max_age: int) -> EffectiveConfig:
        """``/api/admin/origin/config`` 直接改了源站 max-age 后对齐。"""
        self._rev += 1
        self._current = EffectiveConfig(
            mode=self._current.mode,
            max_age=int(max_age),
            versions=dict(self._current.versions),
            rev=self._rev,
            applied_at=time.time(),
            source="origin-config-passthrough",
        )
        return self._current

    # ------------------------------------------------------------------ #
    # 换版主流程
    # ------------------------------------------------------------------ #
    def merge_request(
        self,
        *,
        mode: str | None,
        max_age: int | None,
        public_version: int | None,
        zh_version: int | None,
        en_version: int | None,
        base: EffectiveConfig | None = None,
    ) -> EffectiveConfig:
        """把单笔请求的显式字段合并到“生效前的值”之上（调用方须持锁）。

        ``base`` 默认为最近一次成功提交的配置；换版主流程会先用源站
        ``/admin/state`` 的真实当前值构造只读基线，以兼容经 ``/api/admin/publish``、
        ``/api/admin/origin/config`` 或直接操作源站发生的变更。
        返回的是**候选**配置：rev 取基线 rev + 1；只有源站接受并提交后才成为
        当前生效配置，源站拒绝时不推进 rev。
        """
        base = base or self._current
        requested_versions = {
            "public": public_version,
            "zh": zh_version,
            "en": en_version,
        }
        versions = {
            v: (requested_versions[v] if requested_versions[v] is not None else base.versions[v])
            for v in VARIANTS
        }
        return EffectiveConfig(
            mode=mode if mode is not None else base.mode,
            max_age=max_age if max_age is not None else base.max_age,
            versions=versions,
            rev=base.rev + 1,
            applied_at=time.time(),
            source="switch-mode-request",
        )

    @staticmethod
    def config_from_origin_state(state: dict[str, Any], fallback: EffectiveConfig) -> EffectiveConfig:
        """用源站 /admin/state 构造一份同 rev 的只读基线（不提交、不推进 rev）。"""
        versions = state.get("versions") or {}
        return EffectiveConfig(
            mode=str(state.get("mode", fallback.mode)),
            max_age=int(state.get("max_age", fallback.max_age)),
            versions={v: int(versions.get(v, fallback.versions[v])) for v in VARIANTS},
            rev=fallback.rev,
            applied_at=fallback.applied_at,
            source="pre-switch-origin-read",
        )

    async def apply_switch(
        self,
        *,
        mode: str | None,
        max_age: int | None,
        public_version: int | None,
        zh_version: int | None,
        en_version: int | None,
        origin: Any,
        cache: Any,
        reason_tag: str = "switch-mode",
    ) -> dict[str, Any]:
        """执行一笔换版，返回可直接作为 HTTP 响应体的结果 dict。

        - 成功：提交新 EffectiveConfig、失效全部缓存代次，回执携带本笔专属快照；
        - 源站显式拒绝（status>=400 或 ok=false）：不提交、不失效缓存，
          返回 ``rejected=True`` 与最近一次成功配置；
        - 网络异常：``OriginUpstreamError`` 向上抛出（由全局处理器转 502），
          本方法不提交任何状态。
        """
        async with self._lock:
            self.switch_attempts += 1

            # 合并基线取源站真实当前状态（只读，不推进已提交 rev），
            # 确保“没填的项沿用生效前的值”覆盖 publish/config 等旁路变更。
            base = self._current
            try:
                pre_status, pre_state = await origin.admin_get("/admin/state")
                if pre_status == 200 and isinstance(pre_state, dict):
                    base = self.config_from_origin_state(pre_state, self._current)
            except OriginUpstreamError:
                # 源站不可达时沿用网关最近成功配置；随后的原子调用会抛出/返回错误。
                base = self._current

            merged = self.merge_request(
                mode=mode,
                max_age=max_age,
                public_version=public_version,
                zh_version=zh_version,
                en_version=en_version,
                base=base,
            )
            payload = {
                "mode": merged.mode,
                "max_age": merged.max_age,
                "versions": {v: merged.versions[v] for v in VARIANTS},
            }
            requested = {
                k: v for k, v in (
                    ("mode", mode),
                    ("max_age", max_age),
                    ("public_version", public_version),
                    ("zh_version", zh_version),
                    ("en_version", en_version),
                ) if v is not None
            }

            status, data = await origin.admin_post("/admin/switch", payload)

            origin_ok = (
                status == 200
                and isinstance(data, dict)
                and data.get("ok") is True
                and isinstance(data.get("state"), dict)
            )
            if not origin_ok:
                # 源站明确拒绝（故障注入 409 / 校验 4xx / 5xx 等）：
                # ★ 不推进 effective config、不动缓存 —— 终端仍按最近一次成功配置取模板。
                self.switch_rejected += 1
                event = {
                    "rev": merged.rev,
                    "at": round(time.time(), 3),
                    "result": "rejected",
                    "reason_tag": reason_tag,
                    "requested": requested,
                    "attempted_config": merged.to_dict(),
                    "origin_status": status,
                    "origin_body": data,
                }
                self.history.append(event)
                return {
                    "ok": False,
                    "action": "switch-mode",
                    "rejected": True,
                    "error": "origin_switch_rejected",
                    "origin_status": status,
                    "requested": requested,
                    "attempted_config": merged.to_dict(),
                    "effective_config": self._current.to_dict(),
                    "last_success_config": self._current.to_dict(),
                    "origin_response": data if isinstance(data, dict) else {"_raw": str(data)[:500]},
                }

            # 成功：以源站原子应用后回传的 state 为权威结果（理论上与 merged 一致）。
            ost = data["state"]
            applied = EffectiveConfig(
                mode=str(ost.get("mode", merged.mode)),
                max_age=int(ost.get("max_age", merged.max_age)),
                versions={
                    v: int((ost.get("versions") or {}).get(v, merged.versions[v])) for v in VARIANTS
                },
                rev=merged.rev,
                applied_at=time.time(),
                source=reason_tag,
            )
            self._current = applied
            self._rev = applied.rev
            self.switch_applied += 1

            # 配置提交与缓存代次失效在同一个同步段完成，之间没有 await：
            # 此后发起的模板请求只会看到新配置 + 空/新一代缓存。
            removed = cache.invalidate_all(reason=f"{reason_tag}:rev={applied.rev}:{applied.mode}")

            event = {
                "rev": applied.rev,
                "at": round(time.time(), 3),
                "result": "applied",
                "reason_tag": reason_tag,
                "requested": requested,
                "config": applied.to_dict(),
                "cache_entries_removed": removed,
                "origin_switch_seq": data.get("seq"),
            }
            self.history.append(event)
            return {
                "ok": True,
                "action": "switch-mode",
                "rejected": False,
                "rev": applied.rev,
                "mode": applied.mode,
                "requested": requested,
                # ★ 回执返回“该笔生效时的配置”专属快照，不回读全局状态
                "effective_config": applied.to_dict(),
                "config": applied.to_dict(),
                "cache_entries_removed": removed,
                "origin_state": ost,
                "origin_switch": {
                    "seq": data.get("seq"),
                    "applied": data.get("applied"),
                },
                "cache": cache.snapshot(),
            }
