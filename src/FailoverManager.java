import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Client-side failover manager.
 *
 * Holds the current TCP connection (primary on port 5000, backup on port
 * 6000), performs heartbeat checks with a configurable response timeout and
 * retry threshold, and switches to the other server when the current one
 * stops answering. All socket I/O is serialized on ioLock so heartbeat
 * traffic and user messages can never interleave on the stream, and the
 * failoverInProgress flag guarantees only one failover runs at a time.
 */
public class FailoverManager {

    // ---- Tunables ----
    private static final int PRIMARY_PORT = 5000;
    private static final int BACKUP_PORT = 6000;
    private static final String HOST = "127.0.0.1";
    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int RESPONSE_TIMEOUT_MS = 2000;   // socket read timeout
    private static final int MAX_RETRIES = 3;               // failed heartbeats before failover
    // -------------------

    private static final String HEARTBEAT = "HEARTBEAT";

    private static class Endpoint {
        final String name;
        final int port;
        Endpoint(String name, int port) { this.name = name; this.port = port; }
        String label() { return name + " (" + HOST + ":" + port + ")"; }
    }

    private final Endpoint primary = new Endpoint("PRIMARY", PRIMARY_PORT);
    private final Endpoint backup = new Endpoint("BACKUP", BACKUP_PORT);

    private final Object ioLock = new Object();
    private final AtomicBoolean failoverInProgress = new AtomicBoolean(false);

    private volatile Endpoint current;
    private volatile Socket socket;
    private volatile BufferedReader in;
    private volatile PrintWriter out;

    private volatile boolean serviceAvailable = false;
    private volatile int consecutiveFailures = 0;
    private volatile long firstFailureNanos = -1;  // first failed heartbeat of current outage
    private volatile long outageStartNanos = -1;   // start of the current service outage

    public boolean isServiceAvailable() {
        return serviceAvailable;
    }

    public String currentServerName() {
        return current == null ? "NONE" : current.name;
    }

    /**
     * Connect to the primary server. Returns true on success.
     */
    public synchronized boolean connectInitial() {
        if (connectTo(primary) && handshake()) {
            serviceAvailable = true;
            consecutiveFailures = 0;
            return true;
        }
        serviceAvailable = false;
        return false;
    }

    /**
     * Sends a user message on the current connection.
     * Returns the server response, or null on failure (metrics are updated).
     */
    public String sendMessage(String message) {
        if (!serviceAvailable) {
            return null;
        }
        synchronized (ioLock) {
            if (!serviceAvailable) {
                return null;
            }
            try {
                out.println(message);
                out.flush();
                String response = in.readLine();
                if (response == null) {
                    throw new IOException("connection closed by server");
                }
                Metrics.messageSucceeded();
                return response;
            } catch (IOException | NullPointerException e) {
                Metrics.messageFailed();
                System.out.println("[CLIENT] Send/receive failed: " + e.getMessage());
                // A failed send strongly suggests the server is gone; nudge
                // the heartbeat loop into a failover attempt sooner.
                consecutiveFailures = Math.max(consecutiveFailures, MAX_RETRIES - 1);
                return null;
            }
        }
    }

    /**
     * One heartbeat cycle. Called periodically by the scheduler thread.
     * - If the service is up: send HEARTBEAT; reset or count failures.
     * - If failures reach MAX_RETRIES: declare the server dead and fail over.
     * - If the service is down: try to reconnect to a reachable server.
     */
    public void heartbeatTick() {
        if (!serviceAvailable) {
            attemptReconnect();
            return;
        }

        String reply;
        synchronized (ioLock) {
            try {
                out.println(HEARTBEAT);
                out.flush();
                reply = in.readLine();
                if (reply == null) {
                    throw new IOException("connection closed by server");
                }
            } catch (IOException | NullPointerException e) {
                reply = null;
            }
        }

        if (reply != null && reply.startsWith("HEARTBEAT_OK")) {
            consecutiveFailures = 0;
            firstFailureNanos = -1;
            return;
        }

        if (firstFailureNanos < 0) {
            firstFailureNanos = System.nanoTime();
            outageStartNanos = firstFailureNanos;
        }
        consecutiveFailures++;
        System.out.println("[CLIENT] Heartbeat failed (" + consecutiveFailures
                + "/" + MAX_RETRIES + ") on " + currentServerName());

        if (consecutiveFailures >= MAX_RETRIES) {
            long detectionNanos = System.nanoTime() - firstFailureNanos;
            Metrics.recordFailureDetection(detectionNanos);
            System.out.println("[CLIENT] " + currentServerName()
                    + " declared UNRESPONSIVE. Detection time: "
                    + String.format("%.1f", detectionNanos / 1_000_000.0) + " ms");
            failover();
        }
    }

    /**
     * Switch to the other endpoint. Guarded so only one failover attempt
     * can run at a time; user sends and heartbeats are blocked meanwhile.
     */
    private void failover() {
        if (!failoverInProgress.compareAndSet(false, true)) {
            return;
        }
        try {
            Endpoint dead = current;
            Endpoint target = (dead == primary) ? backup : primary;
            System.out.println("[CLIENT] Attempting failover " + dead.label()
                    + " -> " + target.label());

            closeConnection();
            serviceAvailable = false;

            long connectStart = System.nanoTime();
            boolean ok = connectTo(target) && handshake();
            Metrics.recordBackupConnect(System.nanoTime() - connectStart);

            if (ok) {
                current = target;
                serviceAvailable = true;
                consecutiveFailures = 0;
                long total = System.nanoTime() - outageStartNanos;
                Metrics.recordTotalFailover(total);
                Metrics.recordDowntime(total); // outage lasted the whole failover
                firstFailureNanos = -1;
                outageStartNanos = -1;
                System.out.println("[CLIENT] FAILOVER COMPLETE -> now connected to "
                        + target.label());
                System.out.println("[CLIENT] Total failover time: "
                        + String.format("%.1f", total / 1_000_000.0) + " ms");
                Metrics.printReport();
            } else {
                System.out.println("[CLIENT] SERVICE UNAVAILABLE - " + target.label()
                        + " also unreachable. Retrying periodically.");
            }
        } finally {
            failoverInProgress.set(false);
        }
    }

    /**
     * When the service is fully down, periodically try to reach a server
     * again, trying the endpoint we are not currently pinned to first.
     */
    private void attemptReconnect() {
        if (!failoverInProgress.compareAndSet(false, true)) {
            return;
        }
        try {
            closeConnection();
            Endpoint[] order = (current == primary)
                    ? new Endpoint[]{backup, primary}
                    : new Endpoint[]{primary, backup};
            for (Endpoint e : order) {
                long connectStart = System.nanoTime();
                if (connectTo(e) && handshake()) {
                    Metrics.recordBackupConnect(System.nanoTime() - connectStart);
                    current = e;
                    serviceAvailable = true;
                    consecutiveFailures = 0;
                    long outageStart = outageStartNanos > 0 ? outageStartNanos : System.nanoTime();
                    long total = System.nanoTime() - outageStart;
                    Metrics.recordTotalFailover(total);
                    Metrics.recordDowntime(total);
                    firstFailureNanos = -1;
                    outageStartNanos = -1;
                    System.out.println("[CLIENT] SERVICE RESTORED -> connected to " + e.label());
                    Metrics.printReport();
                    return;
                }
            }
            System.out.println("[CLIENT] SERVICE UNAVAILABLE - both servers unreachable.");
        } finally {
            failoverInProgress.set(false);
        }
    }

    /** Opens a TCP connection with timeouts and assigns the stream fields. */
    private boolean connectTo(Endpoint e) {
        try {
            Socket s = new Socket();
            s.connect(new InetSocketAddress(HOST, e.port), CONNECT_TIMEOUT_MS);
            s.setSoTimeout(RESPONSE_TIMEOUT_MS);
            socket = s;
            in = new BufferedReader(new InputStreamReader(s.getInputStream()));
            out = new PrintWriter(s.getOutputStream(), true);
            current = e;
            System.out.println("[CLIENT] TCP connection established to " + e.label());
            return true;
        } catch (IOException ex) {
            System.out.println("[CLIENT] Cannot connect to " + e.label() + ": " + ex.getMessage());
            closeConnection();
            return false;
        }
    }

    /** Verifies the connection is actually usable with a heartbeat round-trip. */
    private boolean handshake() {
        synchronized (ioLock) {
            try {
                out.println(HEARTBEAT);
                out.flush();
                String reply = in.readLine();
                return reply != null && reply.startsWith("HEARTBEAT_OK");
            } catch (IOException | NullPointerException e) {
                return false;
            }
        }
    }

    private void closeConnection() {
        synchronized (ioLock) {
            try {
                if (socket != null) {
                    socket.close();
                }
            } catch (IOException ignored) {
            }
            socket = null;
            in = null;
            out = null;
        }
    }
}
