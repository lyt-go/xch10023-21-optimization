# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 节点定位与候选轮转

盲领不再总从最早一条查起，而是按节点定位候选，避免同一节点反复捞走自己的超时旧单、拖慢同组后续投递：

- 候选排序优先把**别的节点**持有的超时单轮转出去，本节点反复超时的旧单沉底，再按领取次数、编号排队。
- 同一投递连续超时两次后进入**暂缓**：暂缓期内原节点不可再领，同组其他合格节点仍可经消费组续领接口派出；组外节点任何时刻都返回 403。
- 暂缓到期即恢复边界，原节点与其他节点都可显式领取。
- 每次派单、轮转、超时暂缓都写入候选轮转记录，`GET /api/dispatch/rotations?job_id=...` 可按件核对谁因轮转取得资格、原始暂缓原因。
- 所有领取在 `BEGIN IMMEDIATE` 事务内以条件更新签发租约，并发请求只有一份有效租约，冲突方收到 409。
- 排序变化不会重开已完成投递：原编号重放返回原记录，原回执与续领照常有效。

消费组接口：

- `POST /api/dispatch/groups/{group}/members` 节点入组/回组报到，刷新心跳。
- `POST /api/dispatch/groups/{group}/recover` 消费组读取轮转记录续领：有合格节点的暂缓项实际派出，找不到节点的保留可恢复等待（`waiting`）。
- 领取请求可带 `group` 与可选 `job_id`：带 `job_id` 为显式按件领取，不带则按节点定位顺序盲领。

租约时长、暂缓时长可用环境变量 `DISPATCH_LEASE_SECONDS`、`DISPATCH_HOLD_SECONDS` 调整。
