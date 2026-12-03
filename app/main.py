"""Pod 日志边车发版前预演服务.

POST /rehearse 流程:
  1. 把 Pod 清单 POST 给内置 inject 回调, 注入/复用日志边车, 得到新清单;
  2. 用同一份新清单并发 POST 给两个内置校验回调:
       - cost-label 校验器: metadata.labels["cost-center"] 必须非空;
       - cpu 校验器: 全部容器 CPU requests 之和不得超过上限(毫核);
  3. 裁定:
       - 任一校验器明确拒绝          -> 拒收;
       - inject 回调故障/超时/冲突   -> 拒收;
       - cpu 校验回调故障/超时       -> 拒收;
       - cost-label 校验回调故障/超时 -> 仅记告警, 不影响裁定.
  总时限 timeout_ms 从发起注入调用起算; 届时未完成的回调按故障处理,
  迟到结果被丢弃, 不改变已经做出的裁定.

边车注入规则(spec.containers):
  - 发版人可用 existing_sidecar_name 指认一个已存在(且可能已定制)的边车;
    服务会在原位置只更新它的 CPU requests/limits, 保留镜像/command/args/
    volumeMounts/env 等其余字段.
  - 没有指认时, 自动识别本服务注入过的边车(带注解)以及旧版在"服务配置
    相同"时原样生成的边车(同名、同镜像、默认资源结构、无额外定制字段).
  - 无法确认归属的同名容器绝不被删除或覆盖: 返回冲突并拒收, 不发可发布清单.
  - 发版人用 business_container_name (或 same_name_container_is_business)
    确认同名容器是业务容器后, 保留该容器, 边车自动改用另名注入.
  - 接受后返回的 final_manifest 再次提交时, 依据 Pod 注解复用同一个边车,
    不会重复注入.
"""

from __future__ import annotations

import asyncio
import copy
import os
import time
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

SELF_BASE_URL = os.getenv("SELF_BASE_URL", "http://127.0.0.1:8000")

SIDECAR_NAME = os.getenv("SIDECAR_NAME", "log-sidecar")
SIDECAR_IMAGE = os.getenv("SIDECAR_IMAGE", "fluent/fluent-bit:2.2")
SIDECAR_MEMORY_REQUEST = os.getenv("SIDECAR_MEMORY_REQUEST", "64Mi")
SIDECAR_MEMORY_LIMIT = os.getenv("SIDECAR_MEMORY_LIMIT", "128Mi")

# 注入成功后在 Pod 上留下归属标记, 供 final_manifest 再次提交时复用同一个边车.
SIDECAR_MARKER_ANNOTATION = "sidecar-rehearsal/injected"
SIDECAR_NAME_ANNOTATION = "sidecar-rehearsal/container-name"

# 旧版 build_sidecar 原样生成时允许出现的字段; 多出任何字段都说明被定制过.
LEGACY_SIDECAR_FIELDS = {"name", "image", "resources"}
LEGACY_RESOURCE_FIELDS = {"requests", "limits"}
LEGACY_RESOURCE_QUANTITY_FIELDS = {"cpu", "memory"}

app = FastAPI(
    title="Pod 边车发版前预演",
    description=(
        "模拟「注入/复用日志边车 -> 并发校验」的准入门控: 接收 Pod 清单、CPU 上限(毫核)、"
        "总时限(毫秒), 通过内置 HTTP 回调完成注入与两项校验, 返回各步结果与最终裁定。"
        "已存在的定制边车可由发版人指认, 重跑时原位更新 CPU 并保留镜像/启动参数/挂载;"
        "归属不明的同名容器会保留并报冲突; 确认是业务容器后可另名注入。"
    ),
    version="1.1.0",
)


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #
class Behavior(BaseModel):
    """回调行为注入: 延迟毫秒数 / 是否模拟故障(HTTP 500)."""

    delay_ms: int = Field(default=0, ge=0, description="回调处理前人为睡眠的毫秒数")
    fail: bool = Field(default=False, description="为 true 时回调返回 HTTP 500")


class CallbackBehavior(BaseModel):
    inject: Behavior = Field(default_factory=Behavior)
    cost_label: Behavior = Field(default_factory=Behavior)
    cpu: Behavior = Field(default_factory=Behavior)


class SidecarOptions(BaseModel):
    """边车复用/注入选项, /rehearse 与 /callbacks/inject 共用."""

    sidecar_name: Optional[str] = Field(
        default=None,
        description=(
            "本次要注入的边车容器名, 默认取服务配置 SIDECAR_NAME(log-sidecar)。"
            "若该名字被已确认的业务容器占用, 会自动另名为 `<sidecar_name>-platform`。"
            "复用已存在边车时不改名。"
        ),
    )
    existing_sidecar_name: Optional[str] = Field(
        default=None,
        description=(
            "发版人指认 Pod 中已存在的边车容器名(可指认定制过镜像/启动参数/挂载的边车)。"
            "指认后原位更新其 CPU, 保留其余字段; 未指认时仅自动识别旧版原样生成/本服务注入过的边车。"
        ),
    )
    business_container_name: Optional[str] = Field(
        default=None,
        description=(
            "确认该容器是业务容器而非边车。它会被原样保留; 若与边车名冲突, 边车改用另名注入。"
        ),
    )
    same_name_container_is_business: bool = Field(
        default=False,
        description=(
            "business_container_name 的便捷写法: 确认与 sidecar_name 同名的容器是业务容器, "
            "保留它并另名注入边车。"
        ),
    )


class RehearsalRequest(SidecarOptions):
    pod: dict = Field(description="原始 Pod 清单 (metadata/spec)")
    cpu_limit_millicores: int = Field(ge=0, description="全部容器 CPU requests 之和的上限, 单位毫核")
    timeout_ms: int = Field(gt=0, description="总时限(毫秒), 从发起注入调用起算")
    sidecar_cpu_request_millicores: int = Field(default=100, ge=0, description="注入边车的 CPU request(毫核)")
    callback_behavior: CallbackBehavior = Field(
        default_factory=CallbackBehavior, description="各内置回调的延迟/故障注入"
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "pod": {
                        "metadata": {"name": "orders-api", "labels": {"cost-center": "cc-1234"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "app",
                                    "image": "registry.example.com/orders-api:1.4.2",
                                    "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}},
                                }
                            ]
                        },
                    },
                    "cpu_limit_millicores": 500,
                    "timeout_ms": 3000,
                    "sidecar_cpu_request_millicores": 100,
                    "callback_behavior": {
                        "inject": {"delay_ms": 0, "fail": False},
                        "cost_label": {"delay_ms": 0, "fail": False},
                        "cpu": {"delay_ms": 0, "fail": False},
                    },
                },
                {
                    "pod": {
                        "metadata": {"name": "payments-api", "labels": {"cost-center": "cc-42"}},
                        "spec": {
                            "containers": [
                                {
                                    "name": "app",
                                    "image": "registry.example.com/payments-api:2.0",
                                },
                                {
                                    # 定制过启动参数与挂载的日志边车, 由发版人指认复用
                                    "name": "fluent-custom",
                                    "image": "registry.example.com/fluent-bit:2.1",
                                    "command": ["/fluent-bit/bin/fluent-bit"],
                                    "args": ["-c", "/etc/fluent/custom.conf"],
                                    "volumeMounts": [
                                        {"name": "app-logs", "mountPath": "/var/log/app"}
                                    ],
                                },
                            ],
                            "volumes": [
                                {"name": "app-logs", "emptyDir": {}}
                            ],
                        },
                    },
                    "existing_sidecar_name": "fluent-custom",
                    "cpu_limit_millicores": 500,
                    "timeout_ms": 3000,
                    "sidecar_cpu_request_millicores": 100,
                },
            ]
        }
    }


class InjectPayload(SidecarOptions):
    pod: dict
    sidecar_cpu_request_millicores: int = Field(ge=0)
    behavior: Behavior = Field(default_factory=Behavior)


class ValidateCostLabelPayload(BaseModel):
    pod: dict
    behavior: Behavior = Field(default_factory=Behavior)


class ValidateCpuPayload(BaseModel):
    pod: dict
    cpu_limit_millicores: int = Field(ge=0)
    behavior: Behavior = Field(default_factory=Behavior)


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #
def parse_cpu_millicores(value: Any) -> int:
    """把 k8s CPU 数量("250m" / "0.5" / 1)解析为毫核."""
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(round(float(value) * 1000))
    s = str(value).strip()
    if not s:
        return 0
    if s.endswith("m"):
        return int(round(float(s[:-1])))
    if s.endswith("n"):  # 纳核, 防御性处理
        return int(round(float(s[:-1]) / 1_000_000))
    return int(round(float(s) * 1000))


def build_sidecar(cpu_millicores: int, name: str = SIDECAR_NAME) -> dict:
    return {
        "name": name,
        "image": SIDECAR_IMAGE,
        "resources": {
            "requests": {"cpu": f"{cpu_millicores}m", "memory": SIDECAR_MEMORY_REQUEST},
            "limits": {"cpu": f"{max(cpu_millicores * 2, 100)}m", "memory": SIDECAR_MEMORY_LIMIT},
        },
    }


async def apply_behavior(behavior: Behavior) -> None:
    if behavior.delay_ms > 0:
        await asyncio.sleep(behavior.delay_ms / 1000)
    if behavior.fail:
        raise HTTPException(status_code=500, detail="simulated callback failure")


def update_sidecar_cpu(container: dict, cpu_millicores: int) -> dict:
    """在原容器上只改 CPU 设置, 其余字段(镜像/command/args/挂载/env 等)原样保留.

    requests.cpu 始终更新为新值; limits.cpu 只在原容器本就声明了 CPU limit 时同步更新,
    避免给没有 limit 的定制边车凭空加上 limit、改变其调度/抢占语义.
    """
    updated = copy.deepcopy(container)
    resources = updated.get("resources")
    if not isinstance(resources, dict):
        resources = {}
    requests = resources.get("requests")
    if not isinstance(requests, dict):
        requests = {}
    requests["cpu"] = f"{cpu_millicores}m"
    resources["requests"] = requests

    limits = resources.get("limits")
    if isinstance(limits, dict) and "cpu" in limits:
        limits["cpu"] = f"{max(cpu_millicores * 2, 100)}m"
        resources["limits"] = limits

    updated["resources"] = resources
    return updated


def _annotation(pod: dict, key: str) -> Optional[str]:
    metadata = pod.get("metadata")
    if not isinstance(metadata, dict):
        return None
    annotations = metadata.get("annotations")
    if not isinstance(annotations, dict):
        return None
    value = annotations.get(key)
    return str(value) if value is not None else None


def mark_injected_sidecar(pod: dict, name: str, generated_name: str) -> None:
    """在 Pod 上记录边车归属与实际容器名, 供 final_manifest 再次提交时复用."""
    metadata = pod.setdefault("metadata", {})
    if not isinstance(metadata, dict):
        raise HTTPException(status_code=422, detail="pod.metadata 必须是对象")
    annotations = metadata.get("annotations")
    if not isinstance(annotations, dict):
        annotations = {}
    annotations[SIDECAR_MARKER_ANNOTATION] = "true"
    annotations[SIDECAR_NAME_ANNOTATION] = name
    annotations["sidecar-rehearsal/generated-name"] = generated_name
    metadata["annotations"] = annotations


def _indexes_by_name(containers: list[dict], name: str) -> list[int]:
    return [
        i
        for i, container in enumerate(containers)
        if isinstance(container, dict) and container.get("name") == name
    ]


def matches_legacy_sidecar(container: dict, name: str = SIDECAR_NAME) -> bool:
    """判断容器是否与旧版在相同服务配置下原样生成的边车一致.

    旧版 build_sidecar 只生成 name/image/resources(requests.cpu+memory,
    limits.cpu+memory) 六个叶子字段, 没有任何 command/args/env/volumeMounts.
    CPU 数值会随每次 sidecar_cpu_request_millicores 变化, 因此不作为身份依据;
    内存默认值来自当前服务配置, 服务配置变化时不再自动认领(需发版人指认).
    """
    if not isinstance(container, dict):
        return False
    if container.get("name") != name or container.get("image") != SIDECAR_IMAGE:
        return False
    # 任何额外字段(如 command/args/env/volumeMounts/securityContext)都视为定制
    if set(container) - LEGACY_SIDECAR_FIELDS:
        return False

    resources = container.get("resources")
    if not isinstance(resources, dict) or set(resources) != LEGACY_RESOURCE_FIELDS:
        return False
    requests = resources.get("requests")
    limits = resources.get("limits")
    if not isinstance(requests, dict) or set(requests) != LEGACY_RESOURCE_QUANTITY_FIELDS:
        return False
    if not isinstance(limits, dict) or set(limits) != LEGACY_RESOURCE_QUANTITY_FIELDS:
        return False
    if requests.get("cpu") is None or limits.get("cpu") is None:
        return False
    return (
        requests.get("memory") == SIDECAR_MEMORY_REQUEST
        and limits.get("memory") == SIDECAR_MEMORY_LIMIT
    )


def choose_alternate_sidecar_name(desired: str, containers: list[dict]) -> str:
    """为已确认的业务容器让名, 生成稳定的另名(如 log-sidecar-platform)."""
    base = f"{desired}-platform"
    candidate = base
    suffix = 2
    while _indexes_by_name(containers, candidate):
        candidate = f"{base}-{suffix}"
        suffix += 1
    return candidate


def _conflict(
    pod: dict,
    reason: str,
    message: str,
    container_indexes: list[int],
    resolution: str,
) -> dict:
    containers = pod["spec"]["containers"]
    return {
        "status": "conflict",
        "pod": pod,
        "sidecar": None,
        "conflict": {
            "reason": reason,
            "message": message,
            "containers": [
                {
                    "index": i,
                    "name": containers[i].get("name"),
                    "image": containers[i].get("image"),
                }
                for i in container_indexes
            ],
            "resolution": resolution,
        },
    }


# --------------------------------------------------------------------------- #
# 内置 HTTP 回调: 注入 + 两个校验器
# --------------------------------------------------------------------------- #
@app.post(
    "/callbacks/inject",
    summary="注入或复用日志边车, 返回新清单",
    description=(
        "优先复用发版人指认的边车, 其次复用本服务标记过的边车, 再自动识别旧版原样生成的边车;"
        "复用一律在原位置只更新 CPU. 无法确认归属的同名容器会原样保留并返回 status=conflict."
    ),
)
async def callback_inject(payload: InjectPayload) -> dict:
    await apply_behavior(payload.behavior)
    pod = copy.deepcopy(payload.pod)
    spec = pod.get("spec")
    if not isinstance(spec, dict):
        raise HTTPException(status_code=422, detail="pod.spec 必须是对象")
    containers = spec.get("containers")
    if not isinstance(containers, list) or not containers:
        raise HTTPException(status_code=422, detail="pod.spec.containers 必须是非空列表")
    if not all(isinstance(c, dict) for c in containers):
        raise HTTPException(status_code=422, detail="pod.spec.containers 的每一项必须是对象")

    desired_name = (payload.sidecar_name or "").strip() or SIDECAR_NAME
    confirmed_business = set()
    if payload.business_container_name:
        confirmed_business.add(payload.business_container_name)
    if payload.same_name_container_is_business:
        confirmed_business.add(desired_name)

    reuse_index: Optional[int] = None
    reuse_reason: Optional[str] = None
    notes: list[str] = []

    # ---- 1) 发版人指认的已存在边车(可带任意定制) -------------------------------
    if payload.existing_sidecar_name:
        designated = payload.existing_sidecar_name
        hits = _indexes_by_name(containers, designated)
        if not hits:
            return _conflict(
                pod,
                "designated_sidecar_not_found",
                f"发版人指认的边车容器 {designated!r} 不在 pod.spec.containers 中, 未做任何注入",
                [],
                "检查 existing_sidecar_name, 或去掉指认让服务自动识别",
            )
        if len(hits) > 1:
            return _conflict(
                pod,
                "ambiguous_designated_sidecar",
                f"pod.spec.containers 中存在 {len(hits)} 个名为 {designated!r} 的容器, 无法唯一指认边车",
                hits,
                "先修正 Pod 中的重复容器名再重试",
            )
        reuse_index = hits[0]
        reuse_reason = "designated"

    # ---- 2) 接受后 final_manifest 里的归属注解 ---------------------------------
    if reuse_index is None:
        marked_name = _annotation(pod, SIDECAR_NAME_ANNOTATION)
        if marked_name:
            hits = _indexes_by_name(containers, marked_name)
            if len(hits) == 1:
                reuse_index = hits[0]
                reuse_reason = "marked"
            elif len(hits) > 1:
                return _conflict(
                    pod,
                    "ambiguous_marked_sidecar",
                    f"注解指向的边车容器 {marked_name!r} 在 Pod 中出现了 {len(hits)} 次, 无法复用",
                    hits,
                    "修正重复容器名, 或用 existing_sidecar_name 明确指认",
                )
            else:
                notes.append(
                    f"Pod 注解记录了边车 {marked_name!r}, 但它已不存在; 将按当前清单重新注入"
                )

    # ---- 3) 旧版在相同服务配置下原样生成的边车(未被明确确认为业务容器) --------
    if reuse_index is None:
        legacy_hits = [
            i
            for i, c in enumerate(containers)
            if c.get("name") not in confirmed_business
            and matches_legacy_sidecar(c, SIDECAR_NAME)
        ]
        if len(legacy_hits) == 1:
            reuse_index = legacy_hits[0]
            reuse_reason = "legacy"
        elif len(legacy_hits) > 1:
            return _conflict(
                pod,
                "ambiguous_legacy_sidecar",
                f"Pod 中存在 {len(legacy_hits)} 个与旧版边车原样生成一致的容器, 无法唯一识别",
                legacy_hits,
                "用 existing_sidecar_name 指认其中一个边车容器",
            )

    # ---- 复用: 原位更新 CPU, 不动顺序/镜像/启动参数/挂载 -----------------------
    if reuse_index is not None:
        original = containers[reuse_index]
        updated = update_sidecar_cpu(original, payload.sidecar_cpu_request_millicores)
        containers[reuse_index] = updated
        spec["containers"] = containers
        actual_name = updated.get("name")
        mark_injected_sidecar(pod, actual_name, desired_name)
        if actual_name != desired_name:
            notes.append(
                f"复用已存在边车 {actual_name!r}(指认/识别名), 未改名为 {desired_name!r}, 以保留其原有身份"
            )
        return {
            "status": "ok",
            "pod": pod,
            "sidecar": actual_name,
            "action": "reused",
            "reuse_reason": reuse_reason,
            "sidecar_index": reuse_index,
            "container_count": len(containers),
            "notes": notes,
        }

    # ---- 新注入: 先检查目标名是否与未确认/已确认的业务容器冲突 ----------------
    collisions = _indexes_by_name(containers, desired_name)
    unconfirmed_collisions = [
        i for i in collisions if desired_name not in confirmed_business
    ]
    if unconfirmed_collisions:
        return _conflict(
            pod,
            "unconfirmed_same_name_container",
            (
                f"pod.spec.containers 中已有名为 {desired_name!r} 的容器, 但它与旧版/本服务"
                "原样生成的边车配置不一致, 无法确认它是可复用的边车还是业务容器; "
                "已保留该容器, 未覆盖、未另名注入"
            ),
            unconfirmed_collisions,
            (
                "若它是定制边车, 设置 existing_sidecar_name 指认后原位复用; "
                "若确认它是业务容器, 设置 business_container_name(或 same_name_container_is_business=true), "
                f"边车将以 {desired_name}-platform 另名注入"
            ),
        )

    if collisions:
        injected_name = choose_alternate_sidecar_name(desired_name, containers)
        action = "injected_renamed"
        notes.append(
            f"业务容器 {desired_name!r} 已确认并保留, 边车另名注入为 {injected_name!r}"
        )
    else:
        injected_name = desired_name
        action = "injected"

    containers.append(build_sidecar(payload.sidecar_cpu_request_millicores, injected_name))
    spec["containers"] = containers
    mark_injected_sidecar(pod, injected_name, desired_name)
    return {
        "status": "ok",
        "pod": pod,
        "sidecar": injected_name,
        "action": action,
        "renamed_from": desired_name if action == "injected_renamed" else None,
        "sidecar_index": len(containers) - 1,
        "container_count": len(containers),
        "notes": notes,
    }


@app.post("/callbacks/validate/cost-label", summary="校验 cost-center 标签已填")
async def callback_validate_cost_label(payload: ValidateCostLabelPayload) -> dict:
    await apply_behavior(payload.behavior)
    labels = (payload.pod.get("metadata") or {}).get("labels") or {}
    value = labels.get("cost-center")
    if value is None or str(value).strip() == "":
        return {"allowed": False, "reason": "缺少必填标签 metadata.labels['cost-center']或其值为空"}
    return {"allowed": True, "reason": f"cost-center={value}"}


@app.post("/callbacks/validate/cpu", summary="校验全部容器 CPU requests 不超额")
async def callback_validate_cpu(payload: ValidateCpuPayload) -> dict:
    await apply_behavior(payload.behavior)
    containers = (payload.pod.get("spec") or {}).get("containers") or []
    per_container = []
    total = 0
    for c in containers:
        req = parse_cpu_millicores(((c.get("resources") or {}).get("requests") or {}).get("cpu"))
        per_container.append({"name": c.get("name", "<unnamed>"), "cpu_request_millicores": req})
        total += req
    allowed = total <= payload.cpu_limit_millicores
    return {
        "allowed": allowed,
        "total_cpu_millicores": total,
        "limit_millicores": payload.cpu_limit_millicores,
        "containers": per_container,
        "reason": (
            f"CPU requests 合计 {total}m <= 上限 {payload.cpu_limit_millicores}m"
            if allowed
            else f"CPU requests 合计 {total}m 超过上限 {payload.cpu_limit_millicores}m"
        ),
    }


# --------------------------------------------------------------------------- #
# 编排: 带统一截止时间的回调调用
# --------------------------------------------------------------------------- #
async def post_with_deadline(
    client: httpx.AsyncClient, url: str, payload: dict, deadline: float
) -> tuple[str, Optional[dict], float, str]:
    """在统一截止时间前调用回调.

    返回 (status, data, latency_ms, detail); status ∈ {ok, failed, timeout}.
    超时/故障时不取消底层协程之外不做任何等待, 迟到结果直接被丢弃.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return "timeout", None, 0.0, "发起回调前时限已耗尽"
    start = time.monotonic()
    try:
        resp = await asyncio.wait_for(client.post(url, json=payload), timeout=remaining)
    except asyncio.TimeoutError:
        latency = (time.monotonic() - start) * 1000
        return (
            "timeout",
            None,
            round(latency, 1),
            f"超出剩余时限 {remaining * 1000:.0f}ms, 按故障处理, 迟到结果不改变裁定",
        )
    except httpx.HTTPError as exc:
        latency = (time.monotonic() - start) * 1000
        return "failed", None, round(latency, 1), f"传输错误: {exc!r}"
    latency = (time.monotonic() - start) * 1000
    if resp.status_code != 200:
        return "failed", None, round(latency, 1), f"回调返回 HTTP {resp.status_code}: {resp.text[:200]}"
    return "ok", resp.json(), round(latency, 1), "回调正常完成"


@app.post("/rehearse", summary="边车注入/复用 + 双校验预演")
async def rehearse(req: RehearsalRequest) -> dict:
    started = time.monotonic()
    deadline = started + req.timeout_ms / 1000  # 时限从发起注入起算

    steps: dict[str, dict] = {}
    reasons: list[str] = []
    warnings: list[str] = []

    # httpx 客户端不设自身超时, 统一由 deadline 控制
    async with httpx.AsyncClient(timeout=None) as client:
        # ---- 步骤 1: 注入/复用边车 --------------------------------------------
        status, data, latency, detail = await post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/inject",
            {
                "pod": req.pod,
                "sidecar_cpu_request_millicores": req.sidecar_cpu_request_millicores,
                "sidecar_name": req.sidecar_name,
                "existing_sidecar_name": req.existing_sidecar_name,
                "business_container_name": req.business_container_name,
                "same_name_container_is_business": req.same_name_container_is_business,
                "behavior": req.callback_behavior.inject.model_dump(),
            },
            deadline,
        )
        steps["inject"] = {"status": status, "latency_ms": latency, "detail": detail}
        if status != "ok":
            reasons.append(f"inject_{status}: 边车注入回调{('超时' if status == 'timeout' else '故障')} ({detail})")
            steps["cost_label"] = {"status": "skipped", "detail": "注入失败, 未执行"}
            steps["cpu"] = {"status": "skipped", "detail": "注入失败, 未执行"}
            return _response(False, reasons, warnings, steps, started, req, final_manifest=None)

        inject_status = data.get("status", "ok")
        if inject_status != "ok":
            conflict = data.get("conflict") or {}
            message = conflict.get("message") or "边车注入冲突"
            code = conflict.get("reason") or "unknown"
            steps["inject"].update(
                {
                    "status": "conflict",
                    "sidecar": data.get("sidecar"),
                    "conflict": conflict,
                }
            )
            reasons.append(f"sidecar_conflict[{code}]: {message}")
            steps["cost_label"] = {"status": "skipped", "detail": "注入冲突, 未执行校验"}
            steps["cpu"] = {"status": "skipped", "detail": "注入冲突, 未执行校验"}
            return _response(False, reasons, warnings, steps, started, req, final_manifest=None)

        new_pod = data["pod"]
        steps["inject"].update(
            {
                "sidecar": data.get("sidecar"),
                "sidecar_action": data.get("action"),
                "sidecar_index": data.get("sidecar_index"),
                "reuse_reason": data.get("reuse_reason"),
                "renamed_from": data.get("renamed_from"),
                "container_count": len(new_pod["spec"]["containers"]),
            }
        )
        if data.get("notes"):
            steps["inject"]["notes"] = data["notes"]
            warnings.extend(f"sidecar: {note}" for note in data["notes"])

        # ---- 步骤 2: 两个校验器并发, 使用同一份实际注入后的新清单 --------------
        cost_coro = post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/validate/cost-label",
            {"pod": new_pod, "behavior": req.callback_behavior.cost_label.model_dump()},
            deadline,
        )
        cpu_coro = post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/validate/cpu",
            {
                "pod": new_pod,
                "cpu_limit_millicores": req.cpu_limit_millicores,
                "behavior": req.callback_behavior.cpu.model_dump(),
            },
            deadline,
        )
        (cost_status, cost_data, cost_latency, cost_detail), (
            cpu_status,
            cpu_data,
            cpu_latency,
            cpu_detail,
        ) = await asyncio.gather(cost_coro, cpu_coro)

    # ---- 成本标签校验: 明确拒绝 -> 拒收; 故障/超时 -> 仅告警 ------------------
    if cost_status == "ok":
        if cost_data.get("allowed"):
            steps["cost_label"] = {"status": "ok", "latency_ms": cost_latency, "detail": cost_data["reason"]}
        else:
            steps["cost_label"] = {"status": "rejected", "latency_ms": cost_latency, "detail": cost_data["reason"]}
            reasons.append(f"cost_label_rejected: {cost_data['reason']}")
    else:
        steps["cost_label"] = {"status": cost_status, "latency_ms": cost_latency, "detail": cost_detail}
        warnings.append(
            f"cost_label_validation_{cost_status}: 成本标签校验回调"
            f"{('超时' if cost_status == 'timeout' else '故障')}, 仅记告警不影响裁定 ({cost_detail})"
        )

    # ---- CPU 校验: 明确拒绝或故障/超时 -> 拒收 -------------------------------
    if cpu_status == "ok":
        steps["cpu"] = {
            "status": "ok" if cpu_data.get("allowed") else "rejected",
            "latency_ms": cpu_latency,
            "detail": cpu_data["reason"],
            "total_cpu_millicores": cpu_data["total_cpu_millicores"],
            "limit_millicores": cpu_data["limit_millicores"],
            "containers": cpu_data["containers"],
        }
        if not cpu_data.get("allowed"):
            reasons.append(f"cpu_rejected: {cpu_data['reason']}")
    else:
        steps["cpu"] = {"status": cpu_status, "latency_ms": cpu_latency, "detail": cpu_detail}
        reasons.append(
            f"cpu_validation_{cpu_status}: CPU 校验回调{('超时' if cpu_status == 'timeout' else '故障')} ({cpu_detail})"
        )

    accepted = not reasons
    return _response(accepted, reasons, warnings, steps, started, req, final_manifest=new_pod if accepted else None)


def _response(
    accepted: bool,
    reasons: list[str],
    warnings: list[str],
    steps: dict,
    started: float,
    req: RehearsalRequest,
    final_manifest: Optional[dict],
) -> dict:
    resp: dict[str, Any] = {
        "accepted": accepted,
        "verdict": "accepted" if accepted else "rejected",
        "reasons": reasons,
        "warnings": warnings,
        "timeout_ms": req.timeout_ms,
        "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
        "steps": steps,
    }
    # 拒收时不提供可发布清单; 只有通过时才返回实际注入后的 final_manifest.
    if accepted:
        resp["final_manifest"] = final_manifest
    return resp


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
async def healthz() -> dict:
    return {"status": "ok"}
