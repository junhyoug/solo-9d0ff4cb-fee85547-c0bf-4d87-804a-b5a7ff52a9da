# Pod 日志边车发版前预演

平台侧发版前检查: 给 Pod 注入日志边车后, 它还能否通过准入校验被创建。
本服务在本地完整预演「注入 → 并发校验 → 裁定」链路。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs , 对 POST /rehearse 点 "Try it out" 直接试跑
```

无 Docker 时也可本地跑: `pip install -r requirements.txt && uvicorn app.main:app --port 8000`

## 接口

`POST /rehearse` 接收:

| 字段 | 说明 |
| --- | --- |
| `pod` | 原始 Pod 清单 |
| `cpu_limit_millicores` | 全部容器 CPU requests 之和的上限(毫核) |
| `timeout_ms` | 总时限(毫秒), **从发起注入调用起算** |
| `sidecar_cpu_request_millicores` | 注入边车的 CPU request, 默认 100 |
| `callback_behavior.{inject,cost_label,cpu}` | 内置回调的故障注入: `delay_ms` 延迟 / `fail` 返回 500 |

流程: 调内置 HTTP 回调 `/callbacks/inject` 注入边车 → 用**同一份新清单**并发调
`/callbacks/validate/cost-label`(cost-center 标签非空)与
`/callbacks/validate/cpu`(CPU requests 合计 ≤ 上限)。

## 裁定规则

| 情况 | 结果 |
| --- | --- |
| 任一校验器明确拒绝 | 拒收 |
| 注入回调故障/超时 | 拒收 |
| CPU 校验回调故障/超时 | 拒收 |
| 成本标签校验回调故障/超时 | **仅记告警**, 不影响裁定 |

届时未完成的回调按故障处理, 迟到结果被丢弃、不改变裁定。
响应含 `steps`(各步状态/耗时/明细)、`reasons`、`warnings`, 通过时附 `final_manifest`。

## 实测场景速查

- 边车导致超额: `sidecar_cpu_request_millicores: 150`, app 请求 `400m`, 上限 `500` → 合计 550m, CPU 校验拒绝
- 成本标签校验超时: `timeout_ms: 300` + `callback_behavior.cost_label.delay_ms: 2000` → 告警但放行
- CPU 校验超时: `timeout_ms: 300` + `callback_behavior.cpu.delay_ms: 2000` → 拒收
