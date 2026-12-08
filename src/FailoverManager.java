import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Client-side failover engine.
 *
 * State machine (see ConnectionState):
 *   DISCONNECTED -> CONNECTING -> CONNECTED_PRIMARY / CONNECTED_BACKUP
 *   CONNECTED_* -> FAILING_OVER -> CONNECTED_* | SERVICE_UNAVAILABLE
 *   SERVICE_UNAVAILABLE -> CONNECTING -> CONNECTED_*   (periodic retry)
 *
 * Concurrency model:
 *   - heartbeatTick() is synchronized: heartbeats, failover and reconnect
 *     attempts can never run concurrently with each other.
 *   - sendMessage() only touches the socket under ioLock and only when the
 *     state is CONNECTED_*; a failover holds ioLock while swapping sockets,
 *     so a user message can never write to a half-closed connection.
 *   - failoverRunning (AtomicBoolean) additionally guards re-entrant
 *     failover triggered from outside the tick.
 *
 * Wire protocol (see Protocol): MSG <id> <payload> -> ACK <id> <name> <payload>,
 * HEARTBEAT <seq> -> HEARTBEAT_OK <name> <seq>. Responses are validated by
 * ID/sequence number, so stale or invalid replies are detected rather than
 * silently accepted. Application messages are never auto-retried after an
 * ambiguous failure (the server may have processed them).
 */
public class FailoverManager {

    private final FailoverConfig config;
    private final Metrics metrics;

    private final Object ioLock = new Object();
    private final AtomicBoolean failoverRunning = new AtomicBoolean(false);
    private final AtomicLong messageId = new AtomicLong();
    private final AtomicLong heartbeatSeq = new AtomicLong();

    private volatile ConnectionState state = ConnectionState.DISCONNECTED;
    private volatile Endpoint current;
    private volatile int currentIndex = -1;
    private volatile Socket socket;
    private volatile BufferedReader in;
    private volatile PrintWriter out;

    private int consecutiveFailures = 0;
    private long firstFailureNanos = -1;   // first failed heartbeat of outage
    private long outageStartNanos = -1;    // same, used for interruption metric
    private long unavailableSinceNanos = -1; // entry into SERVICE_UNAVAILABLE
    private long lastFailbackProbeNanos = 0;
    private volatile boolean shutdown = false;

    private ScheduledExecutorService scheduler;

    public FailoverManager(FailoverConfig config, Metrics metrics) {
        this.config = config;
        this.metrics = metrics;
    }

    // ---------------- public state accessors ----------------

    public ConnectionState getState() {
        return state;
    }

    public Endpoint getCurrentEndpoint() {
        return current;
    }

    public boolean isConnected() {
        ConnectionState s = state;
        return s == ConnectionState.CONNECTED_PRIMARY || s == ConnectionState.CONNECTED_BACKUP;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    // ---------------- lifecycle ----------------

    /**
     * Attempts the initial connection, trying endpoints in configured order
     * (primary first, then backups).
     */
    public synchronized boolean start() {
        if (shutdown) {
            return false;
        }
        transition(ConnectionState.CONNECTING);
        for (Endpoint e : config.endpoints) {
            if (tryConnect(e)) {
                onConnected(e);
                return true;
            }
        }
        enterServiceUnavailable("no endpoint reachable at startup.");
        return false;
    }

    /** Starts the periodic heartbeat scheduler (used by the interactive client). */
    public void startHeartbeatScheduler() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat-scheduler");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::heartbeatTickSafe,
                config.heartbeatIntervalMs, config.heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    /** Shuts down the manager: stops the scheduler and closes the socket. */
    public synchronized void shutdown() {
        shutdown = true;
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
        // Update state before closing streams so senders never observe
        // CONNECTED_* with nulled streams.
        transition(ConnectionState.DISCONNECTED);
        closeConnection();
        metrics.closeAvailabilityWindow();
    }

    private void heartbeatTickSafe() {
        try {
            heartbeatTick();
        } catch (Exception e) {
            System.out.println("[CLIENT] Heartbeat error: " + e);
        }
    }

    // ---------------- user messaging ----------------

    /**
     * Sends an application message on the current connection.
     *
     * @return the server payload on success, or null on failure. On an
     *         ambiguous failure (timeout/reset after write) the message is
     *         counted as failed and NOT retried, because the server may
     *         already have processed it.
     */
    public Protocol.AckResult sendMessage(String payload) {
        // Line-based protocol: reject payloads that would break framing.
        // (Protocol.message enforces the same rule; checked early here so
        // the failure is a usage error, not a network failure.)
        if (payload.indexOf('\n') >= 0 || payload.indexOf('\r') >= 0) {
            throw new IllegalArgumentException(
                    "payload must not contain CR or LF (line-based protocol)");
        }
        if (!isConnected()) {
            metrics.appRequestFailed();
            return null;
        }
        long id = messageId.incrementAndGet();
        synchronized (ioLock) {
            if (!isConnected() || out == null || in == null) {
                metrics.appRequestFailed();
                return null;
            }
            try {
                String reply = requestResponse(
                        Protocol.message(id, payload),
                        line -> Protocol.parseAck(line, id) != null,
                        config.responseTimeoutMs);
                Protocol.AckResult ack = Protocol.parseAck(reply, id);
                if (ack == null) {
                    throw new IOException("invalid ACK response");
                }
                metrics.appRequestSucceeded();
                return ack;
            } catch (IOException e) {
                metrics.appRequestFailed();
                System.out.println("[CLIENT] Message " + id + " failed: " + e.getMessage()
                        + " (not retried - outcome ambiguous)");
                // A failed send suggests the peer may be gone; nudge the
                // heartbeat logic toward failover on its next tick.
                consecutiveFailures = Math.max(consecutiveFailures, config.maxRetries - 1);
                return null;
            }
        }
    }

    // ---------------- heartbeat / failover engine ----------------

    /**
     * One monitoring cycle. Synchronized so ticks can never overlap; also
     * invoked directly by tests.
     */
    public synchronized void heartbeatTick() {
        if (shutdown) {
            return;
        }
        switch (state) {
            case CONNECTED_PRIMARY:
            case CONNECTED_BACKUP:
                doHeartbeat();
                break;
            case DISCONNECTED:
            case SERVICE_UNAVAILABLE:
                attemptReconnect();
                break;
            case CONNECTING:
            case FAILING_OVER:
            default:
                break; // another path owns the transition
        }
        maybeFailback();
    }

    private void doHeartbeat() {
        long seq = heartbeatSeq.incrementAndGet();
        String reply;
        synchronized (ioLock) {
            if (out == null || in == null) {
                reply = null;
            } else {
                try {
                    reply = requestResponse(Protocol.heartbeat(seq),
                            line -> Protocol.isHeartbeatOk(line, seq),
                            config.responseTimeoutMs);
                } catch (IOException e) {
                    reply = null;
                }
            }
        }

        if (reply != null) {
            metrics.heartbeatSucceeded();
            consecutiveFailures = 0;
            firstFailureNanos = -1;
            outageStartNanos = -1;
            return;
        }

        metrics.heartbeatFailed();
        if (firstFailureNanos < 0) {
            firstFailureNanos = System.nanoTime();
            outageStartNanos = firstFailureNanos;
        }
        consecutiveFailures++;
        System.out.println("[CLIENT] Heartbeat failed (" + consecutiveFailures
                + "/" + config.maxRetries + ") on " + current.label());

        if (consecutiveFailures >= config.maxRetries) {
            long detection = System.nanoTime() - firstFailureNanos;
            metrics.recordDetection(detection);
            System.out.println("[CLIENT] " + current.label() + " UNRESPONSIVE."
                    + " Detection time: " + String.format("%.1f", detection / 1e6) + " ms");
            failover();
        }
    }

    /**
     * Switches to the next reachable endpoint. Tries every configured
     * endpoint once, in order after the current one (wrapping around, so a
     * recovered primary can be reached again after all backups fail).
     */
    private void failover() {
        if (!failoverRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            long failoverStart = System.nanoTime();
            transition(ConnectionState.FAILING_OVER);
            closeConnection();

            List<Endpoint> order = failoverOrder();
            Endpoint connected = null;
            for (Endpoint e : order) {
                if (tryConnect(e)) {
                    connected = e;
                    break;
                }
            }

            long outageStart = outageStartNanos;
            metrics.recordFailover(System.nanoTime() - failoverStart);
            if (connected != null) {
                onConnected(connected);
                long interruption = outageStart > 0
                        ? System.nanoTime() - outageStart : -1;
                metrics.recordInterruption(interruption);
                System.out.println("[CLIENT] FAILOVER COMPLETE -> " + connected.label()
                        + " (failover " + String.format("%.1f", (System.nanoTime() - failoverStart) / 1e6)
                        + " ms, interruption " + String.format("%.1f", interruption / 1e6) + " ms)");
            } else {
                enterServiceUnavailable("no endpoint reachable. Retrying periodically.");
            }
        } finally {
            failoverRunning.set(false);
        }
    }

    /** Periodic reconnect while DISCONNECTED / SERVICE_UNAVAILABLE. */
    private void attemptReconnect() {
        if (!failoverRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            closeConnection();
            transition(ConnectionState.CONNECTING);

            List<Endpoint> order = failoverOrder();
            Endpoint connected = null;
            for (Endpoint e : order) {
                if (tryConnect(e)) {
                    connected = e;
                    break;
                }
            }

            long outageStart = outageStartNanos;
            long unavailableStart = unavailableSinceNanos;
            if (connected != null) {
                onConnected(connected);
                long interruption = outageStart > 0
                        ? System.nanoTime() - outageStart : -1;
                metrics.recordInterruption(interruption);
                if (unavailableStart > 0) {
                    metrics.recordRecovery(System.nanoTime() - unavailableStart);
                    unavailableSinceNanos = -1;
                }
                System.out.println("[CLIENT] SERVICE RESTORED -> " + connected.label());
            } else {
                enterServiceUnavailable("all endpoints unreachable.");
            }
        } finally {
            failoverRunning.set(false);
        }
    }

    /**
     * Single consistent entry point into SERVICE_UNAVAILABLE: initializes
     * the outage timestamps (first failure / unavailable-since) exactly
     * once so interruption, unavailable-time and recovery metrics are
     * never missing or reset by repeated failed attempts.
     */
    private void enterServiceUnavailable(String detail) {
        long now = System.nanoTime();
        if (outageStartNanos < 0) {
            outageStartNanos = now;
        }
        if (unavailableSinceNanos < 0) {
            unavailableSinceNanos = now;
        }
        transition(ConnectionState.SERVICE_UNAVAILABLE);
        System.out.println("[CLIENT] SERVICE UNAVAILABLE - " + detail);
    }

    /** Endpoints to try, in order, starting after the current index (wraps). */
    private List<Endpoint> failoverOrder() {
        List<Endpoint> all = config.endpoints;
        List<Endpoint> order = new ArrayList<>(all.size());
        int n = all.size();
        int start = (currentIndex + 1) % n;
        for (int k = 0; k < n; k++) {
            order.add(all.get((start + k) % n));
        }
        return order;
    }

    /** Optional failback: probe the primary while sitting on a backup. */
    private void maybeFailback() {
        if (!config.failbackEnabled
                || state != ConnectionState.CONNECTED_BACKUP
                || shutdown) {
            return;
        }
        long now = System.nanoTime();
        if (now - lastFailbackProbeNanos < config.failbackIntervalMs * 1_000_000L) {
            return;
        }
        lastFailbackProbeNanos = now;
        Endpoint primary = config.primary();
        // Total failback time starts BEFORE the health probe and ends only
        // after the validated primary connection is installed. TCP connect
        // and handshake remain separately recorded inside openConnection().
        long failbackStart = System.nanoTime();
        if (!probeEndpoint(primary)) {
            return;
        }
        if (!failoverRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            // Establish AND validate the replacement connection BEFORE
            // touching the working backup connection. If the primary dies
            // between probe and connect, openConnection returns null and we
            // simply stay CONNECTED_BACKUP.
            PendingConnection pending = openConnection(primary);
            if (pending == null) {
                System.out.println("[CLIENT] Failback aborted: " + primary.label()
                        + " became unavailable; staying on " + current.label());
                return;
            }
            installConnection(pending);   // closes the backup socket under ioLock
            onConnected(primary);          // CONNECTED_BACKUP -> CONNECTED_PRIMARY
            // Includes probe + connect + handshake + swap; the swap itself is
            // not reported as the total.
            metrics.recordFailback(System.nanoTime() - failbackStart);
            System.out.println("[CLIENT] FAILBACK COMPLETE -> " + primary.label());
        } finally {
            failoverRunning.set(false);
        }
    }

    // ---------------- connection primitives ----------------

    /**
     * A fully validated connection (TCP connect + heartbeat handshake)
     * that has NOT yet been installed as the active connection. Used by
     * failback so the working backup connection is only replaced after the
     * primary connection is proven good.
     */
    private static class PendingConnection {
        final Socket socket;
        final BufferedReader in;
        final PrintWriter out;
        final Endpoint endpoint;

        PendingConnection(Socket socket, BufferedReader in, PrintWriter out, Endpoint endpoint) {
            this.socket = socket;
            this.in = in;
            this.out = out;
            this.endpoint = endpoint;
        }
    }

    /**
     * Connects and handshakes with an endpoint WITHOUT touching the active
     * connection. Returns null on any failure (socket is closed).
     */
    private PendingConnection openConnection(Endpoint e) {
        metrics.connectAttempted();
        long connectStart = System.nanoTime();
        Socket s;
        try {
            s = new Socket();
            s.connect(new InetSocketAddress(e.host, e.port), config.connectTimeoutMs);
            s.setSoTimeout(config.responseTimeoutMs);
            s.setTcpNoDelay(true);
        } catch (IOException ex) {
            metrics.recordConnect(System.nanoTime() - connectStart);
            System.out.println("[CLIENT] Cannot connect to " + e.label() + ": " + ex.getMessage());
            return null;
        }
        metrics.recordConnect(System.nanoTime() - connectStart);

        long hsStart = System.nanoTime();
        boolean ok = handshake(s, e);
        metrics.recordHandshake(System.nanoTime() - hsStart);
        if (!ok) {
            closeQuietly(s);
            System.out.println("[CLIENT] Handshake failed with " + e.label());
            return null;
        }

        try {
            BufferedReader r = new BufferedReader(
                    new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
            PrintWriter w = new PrintWriter(
                    new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), true);
            metrics.connectSucceeded();
            System.out.println("[CLIENT] Connection to " + e.label() + " established and validated");
            return new PendingConnection(s, r, w, e);
        } catch (IOException ex) {
            closeQuietly(s);
            return null;
        }
    }

    /**
     * Atomically swaps the active connection to a validated pending one.
     * The previous socket is closed under ioLock so in-flight senders never
     * write to a dead connection.
     */
    private void installConnection(PendingConnection c) {
        synchronized (ioLock) {
            Socket old = socket;
            socket = c.socket;
            in = c.in;
            out = c.out;
            current = c.endpoint;
            if (old != null) {
                closeQuietly(old);
            }
        }
    }

    /** Connect + handshake + install. Used when the old connection is already dead. */
    private boolean tryConnect(Endpoint e) {
        PendingConnection c = openConnection(e);
        if (c == null) {
            return false;
        }
        installConnection(c);
        return true;
    }

    /** Validates a fresh socket with a heartbeat round-trip (UTF-8). */
    private boolean handshake(Socket s, Endpoint e) {
        long seq = heartbeatSeq.incrementAndGet();
        try {
            PrintWriter w = new PrintWriter(
                    new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8), true);
            BufferedReader r = new BufferedReader(
                    new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
            w.println(Protocol.heartbeat(seq));
            w.flush();
            if (w.checkError()) {
                return false;
            }
            String reply = r.readLine();
            return Protocol.isHeartbeatOk(reply, seq);
        } catch (IOException ex) {
            return false;
        }
    }

    /** Lightweight probe used by failback: connect + heartbeat + close. */
    private boolean probeEndpoint(Endpoint e) {
        Socket s;
        try {
            s = new Socket();
            s.connect(new InetSocketAddress(e.host, e.port), config.connectTimeoutMs);
            s.setSoTimeout(config.responseTimeoutMs);
        } catch (IOException ex) {
            return false;
        }
        boolean ok = handshake(s, e);
        closeQuietly(s);
        return ok;
    }

    /**
     * Writes a request and reads lines until one satisfies the matcher or
     * the response deadline expires. Non-matching lines (stale ACKs from an
     * ambiguous earlier failure, etc.) are discarded.
     * Must be called with ioLock held and streams installed.
     */
    private String requestResponse(String request, Predicate<String> matcher, int timeoutMs)
            throws IOException {
        out.println(request);
        out.flush();
        if (out.checkError()) {
            throw new IOException("write failed");
        }
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (true) {
            long remainingMs = (deadline - System.nanoTime()) / 1_000_000L;
            if (remainingMs <= 0) {
                throw new SocketTimeoutException("response timeout");
            }
            // Bound EACH blocking read by the REMAINING deadline, not the
            // full socket timeout, so stale responses cannot extend the
            // overall request deadline. ioLock is held, so `socket` is the
            // connection these streams belong to.
            Socket s = socket;
            if (s != null) {
                s.setSoTimeout((int) Math.min(remainingMs, Integer.MAX_VALUE));
            }
            String line = in.readLine();
            if (line == null) {
                throw new EOFException("connection closed by server");
            }
            if (matcher.test(line)) {
                return line;
            }
            System.out.println("[CLIENT] Discarding non-matching response: " + line);
        }
    }

    private void onConnected(Endpoint e) {
        current = e;
        currentIndex = config.endpoints.indexOf(e);
        if (currentIndex < 0) {
            currentIndex = 0;
        }
        consecutiveFailures = 0;
        firstFailureNanos = -1;
        outageStartNanos = -1;
        transition(e == config.primary()
                ? ConnectionState.CONNECTED_PRIMARY
                : ConnectionState.CONNECTED_BACKUP);
    }

    private void transition(ConnectionState next) {
        ConnectionState prev = state;
        state = next;
        boolean wasConnected = prev == ConnectionState.CONNECTED_PRIMARY
                || prev == ConnectionState.CONNECTED_BACKUP;
        boolean isConnected = next == ConnectionState.CONNECTED_PRIMARY
                || next == ConnectionState.CONNECTED_BACKUP;
        if (wasConnected && !isConnected) {
            metrics.noteServiceLost();
        } else if (!wasConnected && isConnected) {
            metrics.noteServiceRestored();
        } else if (next == ConnectionState.SERVICE_UNAVAILABLE) {
            // Covers downtime that began before any connection existed
            // (e.g. initial connect failure). Idempotent.
            metrics.noteServiceLost();
        }
        System.out.println("[CLIENT] State: " + prev + " -> " + next
                + (current != null ? " (" + current.label() + ")" : ""));
    }

    /** Closes the active socket and clears stream references atomically. */
    private void closeConnection() {
        synchronized (ioLock) {
            Socket s = socket;
            socket = null;
            in = null;
            out = null;
            current = null;
            if (s != null) {
                closeQuietly(s);
            }
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
        }
    }
}
