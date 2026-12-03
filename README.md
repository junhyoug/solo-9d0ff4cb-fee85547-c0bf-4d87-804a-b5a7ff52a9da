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
| `sidecar_name` | 期望的边车容器名, 默认服务配置 `SIDECAR_NAME`(`log-sidecar`) |
| `existing_sidecar_name` | 发版人指认 Pod 中已存在的边车(可指认定制过镜像/启动参数/挂载的边车) |
| `business_container_name` | 确认该同名容器是业务容器, 保留它, 边车改用另名注入 |
| `same_name_container_is_business` | 上一字段的便捷写法: 确认与 `sidecar_name` 同名的容器是业务容器 |
| `callback_behavior.{inject,cost_label,cpu}` | 内置回调的故障注入: `delay_ms` 延迟 / `fail` 返回 500 |

流程: 调内置 HTTP 回调 `/callbacks/inject` 注入或复用边车 → 用**同一份实际注入后的清单**并发调
`/callbacks/validate/cost-label`(cost-center 标签非空)与
`/callbacks/validate/cpu`(CPU requests 合计 ≤ 上限)。

## 边车注入规则 (`spec.containers`)

按以下优先级处理, 绝不删除或覆盖无法确认归属的同名容器:

1. **发版人指认** `existing_sidecar_name`: 原位更新该容器的 CPU requests/limits,
   镜像、`command`、`args`、`volumeMounts`、`env` 等**全部原样保留**, 容器顺序不变.
   `requests.cpu` 始终更新; 仅当原容器本就声明了 CPU limit 时才同步改 `limits.cpu`,
   不会给没有 limit 的定制边车凭空添加 limit.
2. **复用 `final_manifest`**: 接受结果里会带注解 `sidecar-rehearsal/injected` 与
   `sidecar-rehearsal/container-name`, 把 `final_manifest` 直接重提时按注解复用同一个边车,
   不会重复注入.
3. **识别旧版原样生成的边车**: 服务配置相同时, 旧版 `log-sidecar` 恰好是
   「同名 + 同镜像 + 仅 `resources.requests/limits` 的 cpu/memory 四个值」, 没有任何
   `command/args/env/volumeMounts` 等字段. 命中则原位复用并更新 CPU.
4. **定制过的边车**不满足第 3 条, 不会被自动认领; 由发版人用 `existing_sidecar_name` 指认.
5. **归属不明的同名容器**: 保留原容器, 返回 `status=conflict`(`sidecar_conflict[...]`), 拒收且
   不提供 `final_manifest`.
6. **确认是业务容器** (`business_container_name` / `same_name_container_is_business`): 保留原名容器,
   边车另名注入为 `<sidecar_name>-platform`(占用时递增后缀); 重跑时依据注解复用同一个另名边车.

## 裁定规则

| 情况 | 结果 |
| --- | --- |
| 任一校验器明确拒绝 | 拒收 |
| 注入回调故障/超时或边车归属冲突 | 拒收 |
| CPU 校验回调故障/超时 | 拒收 |
| 成本标签校验回调故障/超时 | **仅记告警**, 不影响裁定 |

两项校验始终以**实际注入/复用后的清单**为准. 届时未完成的回调按故障处理, 迟到结果被丢弃、不改变裁定.
响应含 `steps`(各步状态/耗时/明细, `inject` 含 `sidecar_action`/`reuse_reason`/冲突详情)、
`reasons`、`warnings`; **仅通过时**附 `final_manifest`, 拒收时不给可发布清单.

## 实测场景速查

- 边车导致超额: `sidecar_cpu_request_millicores: 150`, app 请求 `400m`, 上限 `500` → 合计 550m, CPU 校验拒绝
- 成本标签校验超时: `timeout_ms: 300` + `callback_behavior.cost_label.delay_ms: 2000` → 告警但放行
- CPU 校验超时: `timeout_ms: 300` + `callback_behavior.cpu.delay_ms: 2000` → 拒收
- 另名注入后超额: 业务容器同名占用 `log-sidecar`(`250m`) + app `250m`, 确认业务容器后另名注入
  `log-sidecar-platform`(`100m`) → 合计 600m > 上限 500m, CPU 校验拒绝且不发清单
- 定制边车保留: 指认 `existing_sidecar_name: fluent-custom` 后再跑, 镜像/`command`/`args`/`volumeMounts`
  不变, 只有 CPU 被更新(见 `/docs` 中的第二个示例)
