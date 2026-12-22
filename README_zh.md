# Hermes 房间管理器（QWD）

中心化的房间编排管理器，协调一组 [XYSKY UDP](https://github.com/that-sky-project/that-sky-xysky-udp-team) 房间节点：
把玩家分配到房间、维护集群的实时视图、在房间之间迁移玩家以合并与均衡活跃度。

单进程 Node.js / TypeScript 服务。全部权威状态保存在内存中，没有数据库。

> 独立社区项目，与 thatgamecompany 无隶属或官方合作关系。

## 角色

QWD 不处理任何 UDP 游戏包。它是**控制面**：游戏数据直接在客户端与房间节点之间通过 UDP 传输，
QWD 只决定客户端*应该*使用哪个节点。

```
XYSky / 匹配服务 ──HTTP(S) /allocate──▶ QWD ◀──WebSocket──▶ XYSKY UDP 节点 ──UDP──▶ 客户端
```

- **HTTP JSON API** 由 XYSky / 匹配服务与运维调用。
- **WebSocket 控制通道**（路径 `/`）由房间节点连接并保持长连。

权威划分：**节点**对房间存在性、占用数与玩家在场权威；**QWD** 对分配与迁移决策权威。

协议定义在独立仓库 [`that-sky-qwd-protocol`](../../that-sky-qwd-protocol)（`@that-sky/qwd-protocol`），
管理器和节点共用同一份 schema、错误码和事件/命令定义。

## 环境要求

- Node.js 22 或更高
- npm

## 构建与运行

```bash
npm install
npm run build      # tsc → dist/
npm start          # node dist/main.js
```

开发时：`npm run dev`（监听 `dist/main.js`，修改源码后需先 `npm run build`）。
仅类型检查：`npm run typecheck`。测试：`npm test`。

## 配置

全部配置在 `config.yml` 中（工作目录加载）。**不读取任何环境变量**；未知键会导致启动失败。
配置由 Effect Schema 校验一次，字段名与 `src/config/config.ts` 一致（camelCase）。

**房间容量不是配置项。** 一个房间固定 8 人，这是游戏结构本身；协议 schema 用字面量 `8` 收窄，
任何其他容量都会被拒绝。单次迁移玩家上限固定为 7。

关键配置项：

| 配置 | 默认 | 说明 |
| --- | --- | --- |
| `http.host` / `http.port` | `0.0.0.0` / `1131` | 监听地址；`port: 0` 让系统分配端口 |
| `http.allocatePath` | `/allocate` | 分配路径 |
| `http.apiToken` | `""` | **所有**端点的 Bearer token。空值仅在 loopback 绑定时允许，否则启动拒绝 |
| `http.requestTimeoutMs` | `10000` | 单次分配请求的总期限 |
| `rooms.*` | | 房间缓存容量、候选数、过期时间、填充目标与打分惩罚 |
| `nodes.*` | | 心跳、背压、熔断与断连宽限 |
| `assignment.*` | | 分配结果有效期、影子预留有效期、最大候选尝试 |
| `commands.*` | | 节点命令 ack 超时与未完成上限 |
| `move.*` | | 迁移事务的预留/准备/到达期限、重试与保护关卡 |
| `debug.logBufferSize` | `2000` | `/debug/logs` 环形缓冲大小 |

`move.protectedLevels` 列出不参与 `/allocate` 和普通迁移的关卡 ID。房内玩家切到保护关卡且房间还有其他玩家时，
QWD 收到切图遥测就发起拆分，只把该切图者迁往无玩家、无预留的空房。不等切图、加入或再次迁移的冷却，
但仍要求有效会话、安全目标和正常迁移握手。已独立的保护房不迁移、不合并，不接收 QWD 分配或迁入，
可直接连接 UDP。已有保护玩家的房间若后来混入普通关卡，且没有待隔离的保护关卡切图者，仍可拆出普通关卡。

## HTTP 端点

**所有端点都要求鉴权**，包括 `/healthz` 与 `/metrics`。通过 `Authorization: Bearer <token>`
或 `x-api-token: <token>` 传入。鉴权在路由之前执行，未知路径同样返回 401，不泄露其是否存在。

应答统一为 `{ code, data }`：`code` 是 `@that-sky/qwd-protocol` 的结果码，HTTP 状态由它推导。
分配接口是例外——它始终返回 HTTP 200，`code` 放在 body 中，这是既有调用方契约。

| 方法与路径 | 说明 |
| --- | --- |
| `POST /allocate` | `{ playerId, region?, level? }` → `{ roomId, nodeId, udpHost, udpPort, expiresAt }` |
| `GET /players/:playerId/room` | 玩家所在房间与 UDP 地址；未知玩家 404 |
| `POST /players/rooms` | 批量查询 `{ playerIds: string[] }` → `{ rooms: { [playerId]: RoomLookup \| null } }` |
| `GET /healthz` | 节点健康数、房间数、运行时长 |
| `GET /metrics` | Prometheus 文本格式 |
| `GET /debug/logs` | 内存事件历史；`limit`/`since`/`category`/`roomId`/`playerId` |
| `GET /debug/cluster` | 集群快照；`?summary=1` 只返回汇总 |
| `POST /debug/move` | 运维手动迁移 `{ sourceRoomId, targetRoomId, playerIds }`，见下 |

### 迁移诊断

在 `/debug/logs` 里按 `data.moveId` 对齐同一事务。`groupSize` 是这一笔选中迁移的人数，不是源房总人数。
`roomCountsBefore.source` 和 `.target` 是目标预留席位前 QWD 观察到的人数，分别记录节点上报的
`physicalPlayers`、`reservedSlots` 和镜像未离场名册的 `rosterPlayers`。`playersByLevel` 与
`unknownLevelPlayers` 统计的是镜像名册，可能与实占人数不同。这些数字不是迁移完成后的房间人数，不补写旧日志。

`move.failed` 记录失败阶段与命令结果码；源端身份不匹配时可附 `participantChange`，不打印会话 ID。
若源端因硬绑定拒绝提交，`bondConflict` 会并列记录计划时双方的关卡/代次、源端拒绝时观测到的双方关卡/代次与亲和字节，
以及 QWD 镜像当时的房间、关卡和代次。比较这三组数据可区分「计划到提交期间玩家切图」与「节点镜像落后/节点版本不同」。不记录 `sessionId` 或客户端地址。
提交后，`move.source_rejected` 保留源端结果的 `phase` 和 `reason`；`move.expired` 则记录在哪个阶段超时，以及已知的入场和离场进度。
若目标房在事务已失败后才上报同一 `moveId` 的入场，记录 `move.late_arrival`，不重新开启事务。

### 手动迁移

`POST /debug/move` 是**运维覆盖**，与自动规划走同一套事务，但不能迁入或迁出保护房。在普通房间内：

- 不看亲密度（硬亲和）——可以单独搬走一个已绑定同伴的玩家；
- 不看关卡构成——可以把不同 level 的玩家放在同一组；
- 不看分组上限——可一次指定整个房间；原生迁移报文每组最多 7 人，超过部分由管理器自动分批，
  每批是一个独立事务。

房间必须存在、玩家必须在源房间、目标必须有可用容量。启用保护关卡时，还需要完整玩家身份以排除保护关卡参与者；
关闭保护时，身份不完整的手动迁移仍可只校验在场。

响应为 `{ moves: [...] }`，每个元素是一批的事务结果。


## WebSocket 控制通道

节点连接 `ws(s)://<host>:<port>/?v=2&node=<id>`，**升级请求同样要求鉴权**：token 在握手阶段
以原始 HTTP 401 拒绝，未鉴权的对端不会得到任何套接字状态。协议版本在升级时协商，版本不符的
节点在建立套接字之前就被拒绝。

`node` 参数必须是 `[A-Za-z0-9._-]{1,128}`；缺省时由管理器生成 `connection-<n>`；格式非法直接拒绝。
重连复用同一 `node` ID 可在宽限期内保留原房间。新连接接管时会主动关闭旧连接；ACK 与断线清理都按连接代次隔离。
可在 `/debug/cluster` 和连接生命周期日志中用 `connectedAt` 对齐代次。

控制面是**节点推送的房间镜像**：房间节点对自身状态权威，按连接发布一条有序镜像流，管理器逐帧复刻。

- **上行（节点 → 管理器）**，所有帧带 `v: 2` 与 `_tag` 判别：
  - `hello` —— 房间身份与公告的 UDP 端点；每次连接首先发送，房间 id 冲突后重发。
  - `snapshot` —— 完整房间状态（`seq`、占用、名单）。快照永远整体替换镜像，与旧基线无关。
  - `delta` —— 自 `baseSeq` 起的增量，必须满足 `seq = baseSeq + 1`。基线不符或跳号即判定
    失步：管理器记录缺口并请求 `room.resync`，绝不自己打补丁。
  - `notify` —— 不带序号的提示（`move.result`、`move.completed`、`reservation.expired`、
    `node.draining`、`room.destroyed`）。提示永不改变镜像基线。
  - `ack` —— 回显一个命令 `id` 的结果。
  - `pong` —— 回答管理器的 `ping`，回显探测时间。
- **下行（管理器 → 节点）**：
  - `{ _tag: 'command', v: 2, id, op: {...} }` —— `id` 为正整数，节点必须在 ack 中回显；
    未完成的 id 绝不复用。
  - `{ _tag: 'ping', v: 2, id, at }` —— 存活探针与往返延迟测量。
- **ACK（节点 → 管理器）**：`{ _tag: 'ack', v: 2, id, code, message?, data? }`。管理器校验 ack
  来自命令的目标节点。

管理器每 4 秒探测所有存活套接字（`ping` 帧加 WebSocket ping），静默超过 20 秒的节点被断开，
实测往返时间暴露为 `qwd_node_rtt_ms{node="..."}`。镜像链断裂时每个房间每秒最多触发一次
`room.resync`，并累加 `qwd_mirror_resync_total`。节点套接字关闭时，发往该节点的所有未完成命令
立即失败，不再空等到超时。

帧与命令的完整字段见 `@that-sky/qwd-protocol` 的 `src/control-plane.ts`。

## 代码结构

```
src/
  main.ts                进程入口：装配、信号处理、优雅关闭
  config/                Effect Schema 配置与加载
  logging/               结构化日志（同步写入、敏感字段剥离、致命诊断）
  metrics/               Prometheus 指标注册表
  domain/                房间存储、占位、观测世代、遥测验收（单一 Ref 原子提交）
  allocation/            选房策略、分配持单、端点解析、分配编排
  move/                  活跃度模型、迁移规划器、迁移事务
  node/                  节点注册与准入、命令关联、写入通道、WS 准入、事件应用
  http/                  鉴权、调试日志、Hono 路由
  runtime/               HTTP + WS 服务器与线上帧解析
test/                     vitest 单元与端到端测试
```

设计要点：

- 服务全部用 Effect 编排（依赖注入、结构化并发、类型化错误、超时与重试），只在 `runtime` 与 `main` 的边界处执行。
- 一个 `Ref` 持有全部房间与玩家位置，一次被接受的事件原子提交，读者不会看到半更新的房间。
- 每个工作流只有一种规则实现：占用率、世代排序、预留记账各只有一处。
- 容量记账：真实占用 + 未到达普通预留 + 未到达迁移预留 ≤ 8。

## 当前功能边界

只实现普通 **8 人房间**。千人房观众、活动座位预约等子系统已移除，不提供恢复开关。

## 许可证

[GNU General Public License v3.0](LICENSE)。
