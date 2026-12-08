# Java-Based Automatic Server Failover and Network Service Continuity System

A TCP client-server application demonstrating **application-level automatic
failover**: a client connects to a primary server; when the primary becomes
unresponsive the client detects the failure via heartbeat checks and
establishes a **new TCP connection** to a backup server — no client restart
required. Multiple backups, optional failback, and full metrics are supported.

## Architecture

```
Client ──TCP──> PRIMARY (server.0, default :5000)
   │  heartbeat every heartbeat.interval.ms (default 1s)
   │  response timeout response.timeout.ms (default 2s)
   │  failover after max.retries (default 3) consecutive failures
   └──TCP──> BACKUP-1 (server.1, default :6000) → BACKUP-2 (server.2, ...) ...
```

- **Explicit state machine** (`ConnectionState`): `DISCONNECTED → CONNECTING →
  CONNECTED_PRIMARY / CONNECTED_BACKUP → FAILING_OVER → CONNECTED_* |
  SERVICE_UNAVAILABLE → CONNECTING → CONNECTED_*`.
- **Wire protocol** (`Protocol`), line-based UTF-8 text (payloads may not
  contain CR/LF — they would corrupt the line framing and are rejected
  client-side). Payloads are preserved **byte-for-byte**: everything after
  the `MSG <id> ` / `ACK <id> <server> ` prefix is echoed verbatim, so
  leading/trailing spaces, empty payloads and Unicode survive the round
  trip. `Client` sends the raw input line for the same reason.
  - `HEARTBEAT <seq>` → `HEARTBEAT_OK <serverName> <seq>`
  - `MSG <id> <payload>` → `ACK <id> <serverName> <payload>`
  - IDs/sequence numbers let the client detect stale, duplicated or invalid
    responses; ambiguous message failures are counted but **never retried**
    (the server may already have processed them). All reads share one
    absolute deadline — stale/garbage lines cannot extend a request beyond
    `response.timeout.ms`.
- **Concurrency**: `heartbeatTick()` is synchronized (heartbeats, failover and
  reconnect can never overlap); all socket I/O is serialized on `ioLock`;
  state transitions are atomic with respect to connection swaps.
- **Servers** (`ServiceServer`, shared by primary/backup): bounded worker
  thread pool, semaphore connection limit, per-connection idle timeout,
  graceful shutdown (closes listener + live client sockets + pool),
  structured `[NAME time] [LEVEL]` logs, and connection/message counters.

> TCP does **not** migrate an existing connection. Failover means the client
> deliberately closes the dead socket and opens a **new** connection. There
> is a small, non-zero downtime while failure is detected and the new
> connection is established.

## Project structure

```
NetworkServiceFailover/
├── src/
│   ├── PrimaryServer.java      # entry point, server.0 endpoint
│   ├── BackupServer.java       # entry point, server.1 endpoint
│   ├── ServiceServer.java      # shared server: pool, limits, graceful stop
│   ├── Client.java             # interactive terminal client
│   ├── FailoverManager.java    # state machine, heartbeat, failover, failback
│   ├── FailoverConfig.java     # properties-based configuration
│   ├── Endpoint.java           # host/port/name value type
│   ├── ConnectionState.java    # state machine enum
│   ├── Protocol.java           # MSG/ACK + HEARTBEAT wire format
│   └── Metrics.java            # counters, timers, availability
├── test/
│   ├── TestRunner.java         # minimal test runner (no dependencies)
│   └── FailoverTests.java      # 25 automated scenarios + fake servers
├── classes/                    # compiled output
├── run.sh / run.bat
├── failover.properties.example # copy to failover.properties to configure
└── README.md
```

## Requirements

- Java 11+ (developed/tested on OpenJDK 25). No external dependencies.

## Compile

```bash
# Linux/macOS
./run.sh compile

# Windows
run.bat compile

# Manual:
mkdir -p classes
javac -d classes src/*.java
```

## Automated tests

```bash
./run.sh test        # or: run.bat test
# manual: javac -cp classes -d classes test/*.java
#         java -Dfailover.quiet=true -cp classes TestRunner
```

The suite binds ephemeral ports and drives `heartbeatTick()` directly, so it
runs in a few seconds. It covers: normal operation, primary failure, backup
activation, backup failure → next backup, both servers down, primary/backup
recovery, invalid heartbeat responses, connect timeout, connection reset, 80
concurrent messages, repeated failovers, shutdown during failover, server
shutdown mid-session, opt-in failback, safe failback (probe succeeds but the
replacement connection fails → client stays on backup), strict response
deadlines across stale replies, UTF-8 payloads and newline rejection,
configuration validation, server lifecycle races (shutdown during init /
executor rejection), outage-metric consistency, payload preservation
(spaces/empty/Unicode), strict boolean parsing for `failback.enabled`,
and failback timing (total spans probe → validated install, not just the
socket swap), and interactive-client dispatch (empty/whitespace payloads
sent verbatim, commands still recognized).

Latest verified result: **25 passed, 0 failed**.

## Run — three terminals

| Terminal | Command | Role |
|----------|---------|------|
| 1 | `./run.sh primary` | Primary server (`server.0`, default `:5000`) |
| 2 | `./run.sh backup`  | Backup server (`server.1`, default `:6000`) |
| 3 | `./run.sh client`  | Interactive client |

Client commands (matched on trimmed input): `metrics`/`stats` = statistics,
`status` = connection state, `quit`/`exit` = leave. Any other line —
including an empty line or a whitespace-only line — is sent verbatim as an
application payload (empty payloads and leading/trailing spaces are
preserved end-to-end).

## Simulate primary server failure

- Type `stop` + Enter in the **primary** terminal, or
- `Ctrl+C` there, or `pkill -f PrimaryServer` (Linux/macOS).

The client prints heartbeat failures, then `UNRESPONSIVE`, then
`FAILOVER COMPLETE -> BACKUP-1`, and subsequent messages are ACKed by the
backup. Detection takes roughly `max.retries × (heartbeat interval + up to
response timeout)`; the failover itself is typically tens of ms on localhost.

## Configuration

Copy `failover.properties.example` → `failover.properties` (or pass a path:
`java Client my.properties`). Precedence: `-D` system property > file >
defaults. Key settings:

| Key | Default | Meaning |
|-----|---------|---------|
| `server.N.host/port/name` | `127.0.0.1:5000` PRIMARY, `:6000` BACKUP-1 | endpoints; index 0 = primary, rest = backups tried in order |
| `connect.timeout.ms` | 2000 | TCP connect timeout |
| `response.timeout.ms` | 2000 | per-request read timeout |
| `heartbeat.interval.ms` | 1000 | heartbeat period |
| `max.retries` | 3 | failed heartbeats before failover |
| `failback.enabled` | false | periodically probe primary and return when healthy |
| `failback.interval.ms` | 10000 | failback probe period |
| `server.max.connections` | 50 | per-server connection cap |
| `server.idle.timeout.ms` | 60000 | per-connection idle timeout |
| `server.worker.threads` | 16 | bounded server worker pool size |

Configuration is validated strictly: port values must be 1–65535, every
numeric setting (timeouts, intervals, retries, thread and connection
limits) must be a positive integer, `failback.enabled` accepts only
`true`/`false` (case-insensitive), and endpoint indexes must be contiguous
(`server.0`, `server.1`, … with no gaps). Invalid values abort startup with
a property-specific `IllegalArgumentException`.

## Metrics reported

Separate measurements (all `System.nanoTime()`, client-observed):

- app requests succeeded / failed + success rate
- heartbeats succeeded / failed
- connect attempts / successes + connect duration (avg/last)
- handshake duration, failure detection duration
- failover duration, failback duration (probe → validated install),
  client-observed interruption duration
- time in `SERVICE_UNAVAILABLE`, recovery duration
- **client-observed availability %** — fraction of wall-clock time the
  client considered itself connected. This is *not* an independent
  server-side availability measurement.

## Verified behaviour (this environment)

- E2E run: primary killed → detection ~1.9 s → failover ~46 ms →
  interruption ~2.0 s → messages served by backup → both servers killed →
  `SERVICE UNAVAILABLE` with periodic retries → backup restarted →
  `SERVICE RESTORED` → messaging resumed. Metrics printed throughout.
- Automated suite: 25/25 pass (see `./run.sh test`).
- Failback E2E (with `failback.enabled=true`): primary killed → failover to
  backup → primary restarted → probe succeeds → `FAILBACK COMPLETE ->
  PRIMARY`, subsequent messages served by primary; backup connection
  retained until the replacement was validated.

## Limitations

- Application-level failover only: the client opens a **new** TCP connection;
  no session state is migrated. Messages in flight during the switch are
  lost (counted as failed, never silently duplicated).
- Failback is opt-in (`failback.enabled=true`) and probe-based; default is
  off, so the client stays on the backup after primary recovery.
- Detection latency is bounded by `max.retries × (interval + timeout)`;
  there is no zero-downtime guarantee.
- Availability % is client-observed, not a server-side SLA measurement.
- A single client connection is supported per client instance; the server
  accepts many concurrent clients up to `server.max.connections`.
