"""Pod 日志边车发版前预演服务.

POST /rehearse 流程:
  1. 把 Pod 清单 POST 给内置 inject 回调, 注入日志边车, 得到新清单;
  2. 用同一份新清单并发 POST 给两个内置校验回调:
       - cost-label 校验器: metadata.labels["cost-center"] 必须非空;
       - cpu 校验器: 全部容器 CPU requests 之和不得超过上限(毫核);
  3. 裁定:
       - 任一校验器明确拒绝          -> 拒收;
       - inject 回调故障/超时        -> 拒收;
       - cpu 校验回调故障/超时       -> 拒收;
       - cost-label 校验回调故障/超时 -> 仅记告警, 不影响裁定.
  总时限 timeout_ms 从发起注入调用起算; 届时未完成的回调按故障处理,
  迟到结果被丢弃, 不改变已经做出的裁定.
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

app = FastAPI(
    title="Pod 边车发版前预演",
    description=(
        "模拟「注入日志边车 -> 并发校验」的准入门控: 接收 Pod 清单、CPU 上限(毫核)、"
        "总时限(毫秒), 通过内置 HTTP 回调完成注入与两项校验, 返回各步结果与最终裁定。"
    ),
    version="1.0.0",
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


class RehearsalRequest(BaseModel):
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
                }
            ]
        }
    }


class InjectPayload(BaseModel):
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


def build_sidecar(cpu_millicores: int) -> dict:
    return {
        "name": SIDECAR_NAME,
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


# --------------------------------------------------------------------------- #
# 内置 HTTP 回调: 注入 + 两个校验器
# --------------------------------------------------------------------------- #
@app.post("/callbacks/inject", summary="注入日志边车, 返回新清单")
async def callback_inject(payload: InjectPayload) -> dict:
    await apply_behavior(payload.behavior)
    pod = copy.deepcopy(payload.pod)
    spec = pod.setdefault("spec", {})
    containers = spec.setdefault("containers", [])
    if not isinstance(containers, list) or not containers:
        raise HTTPException(status_code=422, detail="pod.spec.containers 必须是非空列表")
    # 幂等: 先移除同名边车再追加
    containers = [c for c in containers if c.get("name") != SIDECAR_NAME]
    containers.append(build_sidecar(payload.sidecar_cpu_request_millicores))
    spec["containers"] = containers
    return {"pod": pod, "sidecar": SIDECAR_NAME}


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


@app.post("/rehearse", summary="边车注入 + 双校验预演")
async def rehearse(req: RehearsalRequest) -> dict:
    started = time.monotonic()
    deadline = started + req.timeout_ms / 1000  # 时限从发起注入起算

    steps: dict[str, dict] = {}
    reasons: list[str] = []
    warnings: list[str] = []

    # httpx 客户端不设自身超时, 统一由 deadline 控制
    async with httpx.AsyncClient(timeout=None) as client:
        # ---- 步骤 1: 注入边车 ------------------------------------------------
        status, data, latency, detail = await post_with_deadline(
            client,
            f"{SELF_BASE_URL}/callbacks/inject",
            {
                "pod": req.pod,
                "sidecar_cpu_request_millicores": req.sidecar_cpu_request_millicores,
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

        new_pod = data["pod"]
        steps["inject"]["sidecar"] = data.get("sidecar")
        steps["inject"]["container_count"] = len(new_pod["spec"]["containers"])

        # ---- 步骤 2: 两个校验器并发, 使用同一份新清单 -------------------------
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
    if accepted:
        resp["final_manifest"] = final_manifest
    return resp


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
async def healthz() -> dict:
    return {"status": "ok"}
