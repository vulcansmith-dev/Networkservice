# Java-Based Automatic Server Failover and Network Service Continuity System

A TCP client-server application demonstrating **application-level automatic
failover**: a client connects to a primary server (port 5000); when the
primary becomes unresponsive, the client detects the failure via heartbeat
checks and automatically reconnects to a backup server (port 6000) — no
client restart required.

## How it works

- **Protocol** (line-based text over TCP):
  - `HEARTBEAT` → `HEARTBEAT_OK <server>`
  - any other line → `ECHO: <line>`
- **Client** (`Client` + `FailoverManager`) sends a heartbeat every
  **1 s**. Each heartbeat uses a **2 s** socket read timeout. After
  **3 consecutive failures** the current server is declared unresponsive
  and the client opens a **new TCP connection** to the other server.
- If both servers are unreachable the client prints
  `SERVICE UNAVAILABLE` and keeps retrying every heartbeat interval.
- **No failback**: once on the backup, the client stays there even if the
  primary recovers.
- All socket I/O is serialized (`ioLock`) so heartbeats and user messages
  never interleave; a single-flight `AtomicBoolean` prevents concurrent
  failover attempts.

> Note: TCP does **not** migrate an existing connection. Failover means the
> client deliberately closes the dead socket and establishes a **new**
> connection to the backup. There is a small, non-zero downtime while the
> failure is detected and the new connection is established.

## Project structure

```
NetworkServiceFailover/
├── src/
│   ├── PrimaryServer.java    # port 5000
│   ├── BackupServer.java     # port 6000
│   ├── ServiceServer.java    # shared echo/heartbeat server logic
│   ├── Client.java           # interactive terminal client
│   ├── FailoverManager.java  # connection, heartbeat, failover logic
│   └── Metrics.java          # counters and timing statistics
├── classes/                  # compiled output (created by build)
├── run.sh / run.bat          # build & run helpers
└── README.md
```

## Requirements

- Java 11+ (tested on OpenJDK 25). Only `java`/`javac` needed — no
  external dependencies.

## Compile

```bash
# Linux/macOS
./run.sh compile

# or manually:
mkdir -p classes
javac -d classes src/*.java

# Windows
run.bat compile
```

## Run — three terminals

| Terminal | Command | Role |
|----------|---------|------|
| 1 | `./run.sh primary` | Primary server on `127.0.0.1:5000` |
| 2 | `./run.sh backup`  | Backup server on `127.0.0.1:6000` |
| 3 | `./run.sh client`  | Interactive client |

(On Windows use `run.bat primary|backup|client` instead.)

In the client terminal, type any message and press Enter — replies are
echoed by the currently connected server. Type `metrics` for statistics
and `quit` to exit.

## Simulate primary server failure

Pick one:

- Type `stop` + Enter in the **primary server** terminal, or
- press `Ctrl+C` there, or
- from any shell: `pkill -f PrimaryServer` (Linux/macOS) or
  `taskkill /IM java.exe /F` is too broad — prefer closing that window.

Within roughly **4–7 seconds** (3 failed heartbeats × up to 2 s timeout)
the client prints `PRIMARY ... UNRESPONSIVE`, then `FAILOVER COMPLETE`,
and subsequent messages are served by `BACKUP`.

## Test scenarios

1. **Normal operation** — both servers up; client talks to PRIMARY.
2. **Primary failure** — stop primary; client auto-switches to BACKUP.
3. **Backup failure** — after failover, stop backup; client reports
   `SERVICE UNAVAILABLE` and keeps retrying without crashing.
4. **Both down** — stop both; client keeps printing
   `SERVICE UNAVAILABLE` and recovers when a server returns.
5. **Primary recovery** — restart primary while client is on backup;
   client continues using backup (no automatic failback by design).

## Metrics reported

- successful / failed message counts and success rate
- failure detection time (first failed heartbeat → retry threshold hit)
- backup connection establishment time
- total failover time (first observed failure → service restored)
- estimated downtime (same outage window, reported separately)

Timing uses `System.nanoTime()`. Detection time measures from the first
*observed* heartbeat failure, not the instant the server process died.

## Tunables

Edit the constants at the top of `FailoverManager.java`:

| Constant | Default | Meaning |
|----------|---------|---------|
| `CONNECT_TIMEOUT_MS` | 2000 | TCP connect timeout |
| `RESPONSE_TIMEOUT_MS` | 2000 | per-request read timeout |
| `MAX_RETRIES` | 3 | failed heartbeats before failover |

Heartbeat interval is `HEARTBEAT_INTERVAL_MS` in `Client.java` (1000 ms).

## Limitations

- Single backup server; no failback, load balancing, or session
  replication — a new connection means a fresh session.
- Failover is client-initiated only; a dead client cannot fail over.
- Detection latency is bounded by `MAX_RETRIES × (interval + timeout)`.
