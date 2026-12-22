# Hermes Room Manager (QWD)

[English] | [中文](README_zh.md)

Centralised room orchestration manager for the XYSKY UDP room-node cluster: it
allocates players to rooms, keeps a live view of the cluster, and migrates
players between rooms to merge and balance activity.

Single-process Node.js / TypeScript service. All authoritative state lives in
memory; there is no database.

> Independent community project, not affiliated with thatgamecompany.

## Role

QWD handles no UDP game traffic. It is the **control plane**: game data flows
directly between clients and room nodes over UDP, and QWD only decides which
node a client *should* use.

```
XYSky / matching ──HTTP(S) /allocate──▶ QWD ◀──WebSocket──▶ XYSKY UDP nodes ──UDP──▶ clients
```

- **HTTP JSON API** for XYSky / matching services and operations.
- **WebSocket control channel** (path `/`) held open by room nodes.

Nodes are authoritative about room existence, occupancy and player presence;
QWD is authoritative about allocation and migration decisions.

The protocol lives in its own repository, [`that-sky-qwd-protocol`](../../that-sky-qwd-protocol)
(`@that-sky/qwd-protocol`). Manager and nodes import the same schemas, result
codes and event/command definitions.

## Requirements

- Node.js 22+
- npm

## Build and run

```bash
npm install
npm run build      # tsc → dist/
npm start          # node dist/main.js
```

`npm run dev` watches `dist/main.js` (rebuild after editing sources).
Type-check only: `npm run typecheck`. Tests: `npm test`.

## Configuration

Everything lives in `config.yml` (loaded from the working directory). No
environment variables are read, and an unknown key fails startup. The file is
validated once by Effect Schema; key names match `src/config/config.ts`
(camelCase).

**Room capacity is not a setting.** A room holds eight players because that is
the game; the protocol schema narrows capacity to the literal `8` and a single
move carries at most seven.

See `config.yml` for the full annotated sample.

`move.protectedLevels` lists levels excluded from `/allocate` and ordinary moves.
When a connected player switches to a protected level while sharing a room, accepted
telemetry triggers level isolation directly. The entrant is moved to an empty,
unreserved room; established occupants are not moved to make way for the entrant.
This split skips the level-change, join, and re-migration cooldowns, but still needs
a fresh player identity, a safe target and the normal prepare/commit handshake.
An already separate protected room is not moved or merged and accepts direct UDP
joins, not allocations or incoming manager moves. If an established protected
room is observed with another ordinary level and no fresh protected entrant,
level isolation may still separate the ordinary level.

## HTTP endpoints

**Every endpoint requires authentication**, including `/healthz` and `/metrics`.
Supply the token as `Authorization: Bearer <token>` or `x-api-token: <token>`.
Authentication runs before routing, so an unknown path also answers 401 and does
not reveal whether it exists.

Responses share one shape: `{ code, data }`, where `code` is a result code from
`@that-sky/qwd-protocol` and the HTTP status is derived from it. Allocation is
the one exception: it always answers 200 with the code in the body, because
that is the contract existing callers speak.

| Method and path | Purpose |
| --- | --- |
| `POST /allocate` | `{ playerId, region?, level? }` → `{ roomId, nodeId, udpHost, udpPort, expiresAt }` |
| `GET /players/:playerId/room` | Player's room and UDP address; 404 when unknown |
| `POST /players/rooms` | Batch lookup `{ playerIds: string[] }` → `{ rooms: { [id]: RoomLookup \| null } }` |
| `GET /healthz` | Healthy node count, room count, uptime |
| `GET /metrics` | Prometheus text format |
| `GET /debug/logs` | In-memory event history; `limit`/`since`/`category`/`roomId`/`playerId` |
| `GET /debug/cluster` | Cluster snapshot; `?summary=1` returns totals only |
| `POST /debug/move` | Operator move `{ sourceRoomId, targetRoomId, playerIds }`; see below |

### Migration diagnostics

Group `/debug/logs` entries by `data.moveId`. `groupSize` is the number selected
for one transaction, not the source room's size. `roomCountsBefore.source` and
`.target` are manager observations before the target reservation. Each separates
`physicalPlayers` (node-reported), `reservedSlots`, and `rosterPlayers` (non-leaving
mirror entries); `playersByLevel` and `unknownLevelPlayers` describe the mirror
roster, which can lag the physical count. These fields do not describe the room
at completion and are not backfilled into old entries.

`move.failed` identifies the failing stage and command code. A source identity
mismatch may include `participantChange`, without session identifiers. A source
hard-bond rejection includes `bondConflict`: the planned level/generation for
both peers, source-observed levels/generations and affinity byte at commit, and
the manager mirror's room/level/generation at rejection. Comparing all three
views distinguishes a level change during the plan from a stale mirror or a
node version mismatch; session IDs and client addresses are omitted. After
commit, `move.source_rejected` records the source result's `phase` and `reason`;
`move.expired` instead records the deadline stage and known arrival/departure
progress. A target admission reported for an already-failed move is logged as
`move.late_arrival` without reopening the transaction.

### Manual moves

`POST /debug/move` is an **operator override**. It runs the same transaction as the
planner but cannot move into or out of protected rooms. In ordinary rooms:

- affinity bonds are ignored, so a bonded peer may be moved alone;
- level composition is ignored, so one group may span levels;
- the group ceiling is ignored: a whole room may be named at once. A native move
  packet carries at most seven players, so the manager batches the rest, and each
  batch is its own transaction.

Rooms must exist, players must be in the source room, and the target must have
capacity. With protection configured, the manager also needs complete player
identity to rule out protected participants. When protection is disabled, a
manual move can still omit identity and validate presence only.

The reply is `{ moves: [...] }`, one transaction outcome per batch.


## WebSocket control channel

Nodes connect to `ws(s)://<host>:<port>/?v=2&node=<id>`. **The upgrade is
authenticated too**: a refused request gets a raw HTTP 401 before any WebSocket
state exists. The version is negotiated at the upgrade; a node speaking another
protocol version is refused before a socket exists.

`node` must match `[A-Za-z0-9._-]{1,128}`; when absent the manager generates
`connection-<n>`; a malformed value is refused rather than repaired. Reconnecting
with the same id keeps the node's rooms during the grace window. The new socket
replaces and closes the old one; acknowledgements and disconnect cleanup are
scoped to the socket's generation. `/debug/cluster` exposes that generation as
`connectedAt`, which also appears in the connection lifecycle logs.

The control plane is a **node-pushed room mirror**: the node owns the truth about
its room and publishes one ordered stream, and the manager replicates it.

- **Node → manager**, all frames carry `v: 2` and a `_tag` discriminator:
  - `hello` — room identity and advertised UDP endpoint; sent first on every
    connection and after a room id conflict.
  - `snapshot` — a complete room state (`seq`, occupancy, roster). A snapshot
    always replaces the mirror whole, whatever the previous baseline was.
  - `delta` — the change since `baseSeq`, with `seq = baseSeq + 1`. A delta whose
    base does not match, or that skips a sequence number, is a lost thread: the
    manager records a gap and asks for `room.resync` instead of patching it.
  - `notify` — unsequenced hints (`move.result`, `move.completed`,
    `reservation.expired`, `node.draining`, `room.destroyed`). Hints never move
    the mirror baseline.
  - `ack` — result of one manager command `id`.
  - `pong` — answer to a manager `ping`, echoing the probe time.
- **Manager → node**:
  - `{ _tag: 'command', v: 2, id, op: {...} }`. `id` is a positive integer the
    node echoes in its ack; a live id is never reused.
  - `{ _tag: 'ping', v: 2, id, at }` — liveness probe and round-trip measure.
- **Ack**: `{ _tag: 'ack', v: 2, id, code, message?, data? }`. An ack is accepted
  only from the node the command was addressed to.

The manager probes every live socket every 4 s (`ping` plus a WebSocket ping),
drops a node silent for 20 s, and exposes the measured round trip as
`qwd_node_rtt_ms{node="..."}`. A broken mirror chain triggers exactly one
`room.resync` per room per second and increments `qwd_mirror_resync_total`. When
a node socket closes, every pending command addressed to that node fails at once
rather than waiting out its timeout.

Field-level definitions are in `@that-sky/qwd-protocol`'s `src/control-plane.ts`.

## Layout

```
src/
  main.ts                process entry: wiring, signals, graceful shutdown
  config/                Effect Schema config and loader
  logging/               structured logging (sync writes, redaction, fatal path)
  metrics/               Prometheus registry
  domain/                room store, occupancy, observation generation, telemetry acceptance
  allocation/            selection policy, holds, endpoint resolution, orchestration
  move/                  activity model, planner, move transaction
  node/                  node registry and admission, correlation, writer, WS gateway, events
  http/                  auth, debug log, Hono routes
  runtime/               HTTP + WS server and wire frame parsing
test/                    vitest unit and end-to-end suites
```

Design notes:

- Services are Effect workflows (dependency injection, structured concurrency,
  typed errors, timeouts and retries), executed only at the `runtime`/`main`
  boundary.
- One `Ref` holds every room and player location, so an accepted event is
  applied atomically and readers never see a half-updated room.
- Each rule has one implementation: occupancy, generation ordering and reservation
  accounting each live in exactly one place.
- Capacity accounting: physical players + outstanding allocation holds +
  outstanding move reservations ≤ 8.

## Current scope

Ordinary **eight-player rooms** only. The thousand-player audience and event
seating subsystems have been removed and have no re-enable switch.

## Licence

[GNU General Public License v3.0](LICENSE).
