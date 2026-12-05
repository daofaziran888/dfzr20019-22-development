# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 批次确认与投递回执

归集批次确认时，系统在同一事务内持久记录**批次确认快照**（采用的读数、时间窗口与原确认时刻，确认后不可被补写改变）和**每个目标平台的投递意图**，并生成与批次关联的**投递回执**。每条意图以确定性业务编号 `批次编号-目标编号` 幂等写入投递队列：同一批次同一目标的重复确认/重试永远只对应一项待投递并返回原投递号，不同目标各自推进。队列繁忙、提交响应丢失或服务重启后，重新确认或调用续办接口即可凭唯一键对齐原投递，不会重复外发；服务启动时也会自动续办未入队的意图。

```sh
# 分析员确认 B19 并指定两个第三方目标（重复调用同一请求返回原投递号）
curl -X POST http://127.0.0.1:8000/api/batch-confirmations \
  -H 'Content-Type: application/json' \
  -d '{"batch_ref":"B19","analyst":"分析员甲","window":"2026-12-05 08:00-09:00",
       "readings":["位移0.12","应变3.4"],"targets":[
         {"target":"第三方评估平台","target_ref":"PUSH-0003"},
         {"target":"另一评估平台","target_ref":"PUSH-0004"}]}'
# 刷新批次查询：receipts 中每条回执带 delivery_id（原投递号）、reference（原业务编号）与实时状态
curl http://127.0.0.1:8000/api/batch-confirmations/B19
# 未成功创建投递的待办可查；队列恢复后续办（也可直接再次 POST 同一确认）
curl http://127.0.0.1:8000/api/delivery-todos
curl -X POST http://127.0.0.1:8000/api/batch-confirmations/B19/resume
# 回执总览（可按 state / batch_ref 过滤）
curl 'http://127.0.0.1:8000/api/delivery-receipts?batch_ref=B19'
```

投递节点仍用 `/api/dispatch/claim` 领取：响应额外携带 `reference`、`batch_ref`、`target`，第一轮领取接到的就是意图对应的原业务编号；租约有效期内第二轮领取不会得到同一次外发。也可从通用归集批次记录联动：`POST /api/agg_batch/{id}/confirm-dispatch`（请求体同 `targets`），`GET /api/agg_batch/{id}/receipts` 核对该批次采用的读数与原确认时刻。批次回执库路径由 `BATCH_DB`（或 `BATCH_CONFIRM_DB`）指定，未设置时与 `DISPATCH_DB` 同目录。
