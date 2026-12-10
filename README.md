# GSB 热点存储桶在线拆库迁移

热点存储桶从**原库**在线迁往**新分片库**的完整可运行系统。两台目录网关对等受理带
请求号的对象写入/删除，原库预置多桶共用块摘要与 1..12 递增版号；迁移、故障、
回退、切换全过程在双网关并发压测下保持零请求报错，且对象、同桶块引用、去重字节
与按版号去重的队列消息始终与**版号顺序重放**一致。

## 启动（Docker Compose，六个独立容器）

```bash
docker compose up --build
```

| 容器 | 角色 | 宿主端口 | 说明 |
|---|---|---|---|
| `gsb-gateway-a` | 目录网关 A | http://localhost:8081 | 网页控制台 + API |
| `gsb-gateway-b` | 目录网关 B | http://localhost:8082 | 与 A 对等，同一套 API |
| `gsb-old-db` | 原库 | 9101 | 预置数据、全局版号权威、桶路由注册表、持久化日志 |
| `gsb-new-db` | 新分片库 | 9102 | 4 个内部分片，按桶哈希落片 |
| `gsb-mq` | 消息队列 | 9200 | 持久化、按版号去重、版序回放、SSE |
| `gsb-stress` | 并发压测端 | – | 8 写 + 4 读 worker 双网关并发 + 迁移/故障/回退/切库剧情 |

端口可用环境变量覆盖：`GW_A_PORT`、`GW_B_PORT`、`OLDDB_PORT`、`NEWDB_PORT`、`MQ_PORT`、
`STRESS_WORKERS`、`STRESS_RUN_MODE`（`forever` 默认持续压测；`once` 跑完剧情即退出）。

- 网页控制台：<http://localhost:8081>（网关 B 同理 :8082），每 2s 自动刷新。
- 压测结果：`docker compose logs stress` 中查找 `STRESS_SCENARIO_PASS`；
  结构化报告写入 `reports` 卷并可经 `GET /api/stress-report` 查看，网页顶部有横幅。
- 独立契约检查（栈启动后，在宿主机或任一 Node 容器内）：

```bash
node scripts/check.js http://localhost:8081   # 或 bash scripts/check.sh
```

- 2.5 万变更热点桶加固验收（会在独立 `*-<时间戳>` 桶上构造全部边界并在末尾注入
  缺桶/跨桶重号故障，建议对一次性本地栈或全新 compose 项目运行）：

```bash
node scripts/scale-check.js http://127.0.0.1:8081
# 可用 SCALE_EVENTS 调整单桶变更数（默认 25000），SCALE_GW2/OLDDB_URL/NEWDB_URL 覆盖端点
# 全部行为断言通过时输出 SCALE_CHECK_PASS（含 409 字节冲突不发号不推队列、归零重写
# 按新值、跨桶同号不同版号、25k 在线切库核对 0、BUCKET_MOVED 栅栏重投、过期进度被拒、
# 缺桶与同库跨桶重号必报差额、MQ 同版异容 409）。
```

> 本项目零 npm 依赖，所有服务只用 Node.js 内置模块；Docker 构建只需 `node:22-alpine`
> 基础镜像，不需要 `npm install`。

## 本地无 Docker 验证

```bash
bash scripts/local-up.sh     # 用本机 node 起全部五个服务进程（压测另跑）
GATEWAYS=http://127.0.0.1:8081,http://127.0.0.1:8082 \
OLDDB_URL=http://127.0.0.1:9101 NEWDB_URL=http://127.0.0.1:9102 MQ_URL=http://127.0.0.1:9200 \
REPORT_FILE="$PWD/scripts/local-data/reports/stress-report.json" \
RUN_MODE=once node services/stress/client.js   # 跑完整剧情后退出，退出码 0 即通过
node scripts/check.js http://127.0.0.1:8081   # 25 项契约断言 -> CHECK_ALL_PASS
node scripts/scale-check.js http://127.0.0.1:8081  # 2.5 万变更 + 边界验收 -> SCALE_CHECK_PASS
bash scripts/local-down.sh
```

> `services/stress/client.js` 的内置默认端点是 Compose 服务名（`gateway-a:8080`
> 等）；本机直跑时按上面的环境变量指向 `127.0.0.1` 端口即可。

## 预置数据（原库，版号 1..12）

四个桶 `imgs / docs / video / archive`，块摘要在**桶间共享**、引用计数**按桶独立**：

| 桶 | 现存对象 | 在用块（引用数） | 去重字节 |
|---|---|---|---|
| imgs | 3 | `blk-alpha`×2、`blk-beta`×1 | 3072 |
| docs | 3 | `blk-beta`×2、`blk-delta`×1 | 2560 |
| video | 2 | `blk-gamma`×2 | 4096 |
| archive | 2 | `blk-alpha`×1、`blk-delta`×1 | 1536 |

其中 `blk-alpha` 同时被 imgs/archive 引用，`blk-beta` 同时被 imgs/docs 引用，
`blk-delta` 同时被 docs/archive 引用——用于验证跨库/跨桶不会混算引用。

## 核心一致性设计

1. **单一版号权威**：原库持有全局单调序列。原库受理的变更直接 `++seq`；
   新分片库受理的变更通过 `POST old-db /internal/seq/alloc`（以**按桶隔离的**
   请求号键 `newdb:<bucket>:<request_id>` 为幂等键）取号。因此版号永远高于历史
   高水位且跨两库唯一、无空洞（1..seq 与事件集合对齐）；不同桶即使使用相同
   `request_id` 也各取一个全局唯一递增版号，不会撞号导致 MQ 按版号去重丢通知。
2. **请求号按桶幂等**：每个桶存储维护 `request_id -> 结果`（含拒收结果）。同号重试
   在同一存储内返回原版号/原拒收，不改状态、不重复发通知；迁移把幂等记录连同
   事件历史一起搬到新库（原库提供 `/internal/buckets/:b/idem`，回填首批与切换
   最终追平均全量拷贝），切库后旧请求号重试仍命中。
3. **拒收不发号**：删除前校验路径存在；同桶**在用块**（引用数 > 0）的摘要必须与
   已记录字节数一致，冲突返回 `409 BLOCK_BYTES_CONFLICT`。两类拒收都不分配版号、
   不发队列通知，并把拒收结果按请求号持久化；同号重试返回同一拒收。
4. **同桶块引用串行状态机**：每个桶的写操作在该桶的异步互斥锁内完成
   “幂等检查 → 校验（含块字节冲突）→ 取版号 → reducer 改对象/引用 → 单条持久化提交 → 发 MQ”。
   覆盖写先释放旧块引用再挂新块；删除递减到 0 即回收，并**同时清除该摘要的字节
   记录**——因此引用归零后用同一摘要重写可以按新字节数计值；共享块只按不同摘要
   计一次字节。reducer 用版本索引 + 有序插入，2.5 万事件重放为线性，不会随桶变大
   退化为 O(n²)。
5. **迁移走版序事件重放而非快照合并**：
   - `migrate`：原库路由置 `migrating`（**写入始终仍走原库**），网关上的回填循环
     按版号分页拉取原库事件（游标分页，无 1 万/2 万条截断），幂等灌入新库对应
     分片，批量帧追加 + 单次 fsync 持久化，持续追平；可注入
     `fault=backfill-half` 在复制 6 条后失败，路由自动回到 `serving-old`。
   - `rollback`（切换前）：路由回 `serving-old`，清空新库该桶分片副本；
     回填循环通过 run_id/状态自检退出；服务端进度接口只接受 `state=migrating`
     且 `run_id` 匹配的回填进度，过期回填状态无法改坏已切或已退路由。
     原库全程未被迁移改动，已确认变更不丢。
   - `cutover`：CAS 置 `cutting` 屏障（网关写请求在此短等，不报错）→ 等原库
     in-flight 归零 → **游标分页全量**最终追平事件+幂等记录（bulk ingest 放宽
     请求体上限）→ 比对两端状态指纹 → CAS 置 `serving-new` 并把网关写路由切到新库
     → 清除原库该桶记录（全局序列与路由注册表保留在原库）。
   - **原库路由栅栏**：原库写入口在桶锁内首先检查路由，非 `serving-old/migrating`
     （`cutting/serving-new`）一律 `409 BUCKET_MOVED`，不建桶状态、不发号、不写
     幂等；网关收到后用同一请求号重新解析路由并改投当前承载库。切换中越过 CAS 的
     在途写由 inflight 排空 + 最终追平覆盖；CAS 之后才到达的晚到写被栅栏拒收并经
     网关重投新库——切完清旧后晚到原库的在途写既不会残留旧记录，新库也不会丢该
     确认对象。
6. **队列按版号去重**：MQ 持久化追加日志，`/publish` 以 `version` 为主键去重；
   同版号同内容为幂等重试，同版号不同内容返回 `409 VERSION_CONTENT_CONFLICT`
   （不再静默吞掉跨桶撞号通知）；各库启动时把本地完整事件历史向 MQ 做幂等补推。
   MQ 消息列表支持 `after` 游标分页，网关核对逐页拉全（单桶 2.5 万条也不截断）。
   `GET /api/reconcile` 逐桶用版序重放结果比对物化状态、块引用、去重字节，并核对
   MQ 版号集合/顺序；**路由指向但目标库缺桶时判 `bucket_target_missing` 差额**
   （不再把空对空误报 0）；全局核对读取原库路由注册表覆盖全部已登记桶，跨两库
   检测版号重复/序列空洞，并把**同一库内不同桶共用版号**判为
   `cross_bucket_version_collision` 差额。

## HTTP API（网关 A/B 完全相同）

```
GET  /                                  网页控制台
GET  /health                            存活
GET  /api/overview                       全部桶汇总（位置/进度/计数/去重字节/失败/差额）
GET  /api/buckets/:b                    桶详情（路由+状态+最近事件+本网关计数）
GET  /api/buckets/:b/objects            现存对象
GET  /api/buckets/:b/blocks             同桶块引用与去重字节
GET  /api/buckets/:b/events?after=&limit=
POST /api/buckets/:b/write              {request_id, op:"put|delete", path, digest, bytes}
PUT  /api/buckets/:b/objects            put（同上字段，request_id 可放 x-request-id）
DELETE /api/buckets/:b/objects?path=…&request_id=…
POST /api/buckets/:b/migrate            {fault?:"backfill-half"}
POST /api/buckets/:b/cutover
POST /api/buckets/:b/rollback
GET  /api/buckets/:b/reconcile
GET  /api/reconcile                      全局跨库核对
GET  /api/mq/messages?bucket=&limit=
GET  /api/mq/stats
GET  /api/metrics
GET  /api/stress-report
```

写响应：成功 `200 {ok:true, version, request_id, replayed?}`；删缺失 `409
{code:"OBJECT_NOT_FOUND"}`（无版号）；同桶在用块摘要上报不同字节数 `409
{code:"BLOCK_BYTES_CONFLICT"}`（不分配版号、不推队列，拒收结果按请求号持久化）；
上游故障 `502`，客户端可用同一请求号重试。桶已切到新库后晚到原库的写由原库路由
栅栏返回 `409 {code:"BUCKET_MOVED"}`，网关自动用同一请求号改投当前承载库。

## 压测剧情（`services/stress/client.js`）

1. 8 个写 worker + 4 个读 worker 经两个网关对四个桶持续混合 put/delete/读（对象、块引用、
   事件、总览），含跨 worker 热路径竞争与同摘要共享块；网络重试复用同一请求号。
2. `video`：注入回填中途故障 → 断言原库续接、故障后写入与同号重试返回同版号、
   重放核对 0 差额 → 回退并确认新分片副本清空。
3. `docs`：干净迁移追平 → 切换前回退 → 断言原库状态与核对一致。
4. `imgs`：干净迁移 → 切换 → 断言新库承载、原库记录已清、共享块引用正确、
   切换后双网关写入版号 >12 且唯一、逐桶+全局核对全绿、其余三桶仍在原库。
5. 报告写 `/reports/stress-report.json` 并推送两个网关；`forever` 模式下持续加压并
   每 10s 全局核对、刷新报告。

## 目录结构

```
docker-compose.yml  Dockerfile  package.json  README.md
services/lib/core.js          状态机/持久日志/HTTP/哈希等共享内核
services/olddb/server.js      原库 + 版号权威 + 路由注册表
services/newdb/server.js      4 分片新库
services/mq/server.js         版号去重队列
services/gateway/server.js    双实例目录网关（API + 迁移编排 + 核对 + 托管网页）
services/stress/client.js     并发压测端 + 迁移剧情 + 报告
web/index.html                中文监控/操作控制台
scripts/local-up.sh / local-down.sh / check.js / check.sh
scripts/scale-check.js        2.5 万变更切库 + 本次全部边界修复的端到端验收
```

## 验证信号

- `docker compose up --build` 后约 10–30s，`docker compose logs stress` 出现
  `===== STRESS_SCENARIO_PASS =====` 与 `STRESS_SCENARIO_PASS`（34 项断言全过：
  故障续接、同号重试同版号、两次回退、切库清旧、共享块引用、跨库版号唯一连续、
  逐桶/全局版序重放 + MQ 版号去重）。
- 结构化报告：`docker compose exec stress cat /reports/stress-report.json`
  或 `curl http://localhost:8081/api/stress-report`；网页顶部有通过横幅。
- `node scripts/check.js http://localhost:8081` 输出 `CHECK_ALL_PASS`（25 项
  API 契约断言，覆盖种子统计、幂等、拒收不发号、引用增减、迁移/回退/切换、
  全局核对）。
- 本机无 Docker 时用 `bash scripts/local-up.sh` 起五个 Node 进程，再以
  `RUN_MODE=once node services/stress/client.js`（端点用环境变量指向
  `127.0.0.1`，见上文命令）跑完整剧情（退出码 0 即通过）。
  开发期实测：8 写 + 4 读 worker 下累计 1.3 万+ 操作、6 轮周期全局核对均
  `diffCount:0`、系统/读错误为 0；代码全部通过 `node --check`，Compose YAML
  经解析校验恰为六个服务。
- `node scripts/scale-check.js http://127.0.0.1:8081` 对最终代码实测
  **59 项断言全部通过（`SCALE_CHECK_PASS`，退出码 0）**：单桶 25,000 条变更
  （实测约 306 ops/s）在切换窗口并发写入下无报错完成在线切库，逐桶/全局核对均
  `diffCount:0`，25,144 条事件与同数 MQ 消息经游标分页全部对齐；另覆盖字节冲突
  409 不发号不推队列、归零重写按新值、跨桶同请求号取不同全局版号、`BUCKET_MOVED`
  栅栏重投不丢不残、过期回填进度被拒、缺桶与同库跨桶重号必报差额、MQ 同版异容
  409。同一份最终代码上 `scripts/check.js` 输出 `CHECK_ALL_PASS`（25 项），
  `RUN_MODE=once` 压测剧情输出 `STRESS_SCENARIO_PASS`（34 项断言、0 系统错误）。

## 持久化

各容器数据通过命名卷持久化：`old-data`、`new-data`、`mq-data`、`reports`。
每个数据库都是 append-only JSONL 提交日志，启动时重放重建内存状态；删除桶记录以
`purge/reset` 记录或重置分片日志实现。彻底重跑：`docker compose down -v`。
