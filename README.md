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

## 监测空窗结案与覆盖率快照

归集批次在某桥段、某采集时段没有可用读数时，由值守人员通过结案接口明确空窗原因并生成不可变回执。原因只接受三种（中文或代码均可）：`计划停采`（`planned_stop`）、`未收到数据`（`no_data`）、`全部被质量拦截` / `质量全拒`（`quality_rejected`）。

```sh
# 提交结案申请（申请编号幂等：同编号同内容重复提交/查询返回原回执；同编号不同内容返回 409）
curl -X POST http://127.0.0.1:8000/api/gap-closure/applications -H 'Content-Type: application/json' -d '{
  "申请编号":"B08-NIGHT-001","覆盖桥段":"B08",
  "时间窗口":"2026-12-04 20:00:00~2026-12-05 08:00:00",
  "空窗原因":"未收到数据","值守人员":"夜班林","负责人":"周负责","应采读数":120}'
# 凭原申请编号重复查询原回执（也可用 GET /api/gap-closure/receipts/{回执编号}）
curl http://127.0.0.1:8000/api/gap-closure/applications/B08-NIGHT-001
# 网关迟到的处理证明：按证明自身真实采集时段归属到唯一窗口，不覆盖原回执；跨结案点自动生成更正
curl -X POST http://127.0.0.1:8000/api/gap-closure/evidence -H 'Content-Type: application/json' -d '{
  "证明编号":"CERT-GW-B08-NIGHT-9","覆盖桥段":"B08",
  "采集时段":"2026-12-04 20:00~2026-12-05 08:00","有效读数":118,"负责人":"周负责"}'
# 负责人处理更正：uphold_caliber（采用已核准口径）/ apply_correction（生成新版本快照）/ reject
curl -X POST http://127.0.0.1:8000/api/gap-closure/corrections/{更正编号}/resolve -H 'Content-Type: application/json' \
  -d '{"decision":"采用已核准口径","operator":"周负责"}'
# 消费空窗办结凭据生成覆盖率快照：应采分母排除计划停采，保留未收到数据与质量全拒时段
curl -X POST http://127.0.0.1:8000/api/gap-closure/snapshots -H 'Content-Type: application/json' \
  -d '{"application_numbers":["B08-DAY-001","B08-NIGHT-001","B09-QREJ-001"],"operator":"值守赵"}'
curl http://127.0.0.1:8000/api/gap-closure/snapshots/{快照编号}
```

同一组接口同时挂在 `/api/gap_closure`、`/api/gap-close`、`/api/gap_close`、`/api/gap-closes`、`/api/gap-closures`、`/api/gaps`、`/api/gap` 前缀下；覆盖率另有 `/api/coverage/snapshots` 与 `/api/stats/gap-coverage-snapshots` 别名。质量全拒窗口的所拒读数依据随回执与证据持久化（`所拒读数依据` / `rejected_basis`）。存储为 `runtime/gap_closure.sqlite3`（可用环境变量 `GAP_CLOSURE_DB` 覆盖），写事务串行化，并发重复提交同一申请只产生一份回执。领域测试见 `backend/tests/test_gap_closure.py`。
