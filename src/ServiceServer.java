import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared TCP service used by both primary and backup servers.
 *
 * Speaks the Protocol wire format (HEARTBEAT -> HEARTBEAT_OK,
 * MSG -> ACK). Uses a bounded worker thread pool, a semaphore-based
 * connection limit, per-connection idle timeouts, and graceful shutdown.
 * Typing "stop"/"quit" in the server terminal (or calling shutdown())
 * stops accepting connections, closes live client sockets and terminates
 * the worker pool.
 */
public class ServiceServer {

    private enum Level { INFO, WARN, ERROR }

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final boolean QUIET = Boolean.getBoolean("failover.quiet");

    private final int port;
    private final String name;
    private final int maxConnections;
    private final int idleTimeoutMs;
    private final int workerThreads;
    private final FailoverConfig config;
    private final boolean consoleWatcher;

    private ServerSocket serverSocket;
    private ExecutorService pool;
    private Semaphore connectionPermits;
    private final Set<Socket> liveClients = ConcurrentHashMap.newKeySet();
    private volatile boolean running = true;
    private volatile int boundPort = -1;

    // Stats for tests/monitoring.
    private final AtomicLong connectionsAccepted = new AtomicLong();
    private final AtomicLong connectionsRejected = new AtomicLong();
    private final AtomicLong messagesHandled = new AtomicLong();
    private final AtomicLong heartbeatsHandled = new AtomicLong();

    public ServiceServer(int port, String name) {
        this(port, name, FailoverConfig.load());
    }

    public ServiceServer(int port, String name, FailoverConfig config) {
        this(port, name, config, true);
    }

    public ServiceServer(int port, String name, FailoverConfig config, boolean consoleWatcher) {
        this.port = port;
        this.name = name;
        this.config = config;
        this.consoleWatcher = consoleWatcher;
        this.maxConnections = config.serverMaxConnections;
        this.idleTimeoutMs = config.serverIdleTimeoutMs;
        this.workerThreads = config.serverWorkerThreads;
    }

    private void log(Level level, String message) {
        if (QUIET) {
            return;
        }
        System.out.println("[" + name + " " + LocalTime.now().format(TS) + "] ["
                + level + "] " + message);
    }

    private void info(String m) { log(Level.INFO, m); }
    private void warn(String m) { log(Level.WARN, m); }
    private void error(String m) { log(Level.ERROR, m); }

    /** Actually bound port (useful when constructed with port 0). */
    public int getPort() {
        return boundPort;
    }

    public long connectionsAccepted() { return connectionsAccepted.get(); }
    public long connectionsRejected() { return connectionsRejected.get(); }
    public long messagesHandled() { return messagesHandled.get(); }
    public long heartbeatsHandled() { return heartbeatsHandled.get(); }

    public void start() {
        if (consoleWatcher) {
            startConsoleWatcher();
        }
        // Synchronized with shutdown(): if shutdown() runs during init it
        // either completes first (running==false -> we clean up below) or
        // blocks until init finishes and then closes everything itself.
        synchronized (this) {
            try {
                serverSocket = new ServerSocket(port);
                boundPort = serverSocket.getLocalPort();
                pool = Executors.newFixedThreadPool(workerThreads, r -> {
                    Thread t = new Thread(r, name.toLowerCase() + "-worker");
                    t.setDaemon(true);
                    return t;
                });
                connectionPermits = new Semaphore(maxConnections);
            } catch (IOException e) {
                error("Cannot bind port " + port + ": " + e.getMessage());
                throw new IllegalStateException("Cannot bind port " + port, e);
            }
            if (!running) {
                // shutdown() was requested while we were initializing.
                try {
                    serverSocket.close();
                } catch (IOException ignored) {
                }
                pool.shutdown();
                info("Startup aborted by shutdown request.");
                return;
            }
        }
        info("Listening on port " + boundPort
                + " (workers=" + workerThreads + ", maxConn=" + maxConnections + ")");

        while (running) {
            try {
                Socket client = serverSocket.accept();
                if (!connectionPermits.tryAcquire()) {
                    connectionsRejected.incrementAndGet();
                    warn("Connection limit reached; rejecting "
                            + client.getInetAddress().getHostAddress());
                    closeQuietly(client);
                    continue;
                }
                connectionsAccepted.incrementAndGet();
                liveClients.add(client);
                info("Client connected: " + peer(client));
                try {
                    pool.submit(() -> handleClient(client));
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    // Shutdown raced with accept: release resources cleanly.
                    liveClients.remove(client);
                    connectionPermits.release();
                    connectionsRejected.incrementAndGet();
                    warn("Worker pool shutting down; rejecting " + peer(client));
                    closeQuietly(client);
                }
            } catch (IOException e) {
                if (running) {
                    error("Accept error: " + e.getMessage());
                }
            }
        }
        info("Accept loop stopped.");
    }

    private void startConsoleWatcher() {
        Thread console = new Thread(() -> {
            try {
                BufferedReader consoleIn = new BufferedReader(new InputStreamReader(System.in));
                while (running) {
                    String line = consoleIn.readLine();
                    if (line == null) {
                        return; // stdin closed; keep serving
                    }
                    if (line.equalsIgnoreCase("stop") || line.equalsIgnoreCase("quit")) {
                        info("Shutdown command received.");
                        shutdown();
                        return;
                    }
                }
            } catch (IOException ignored) {
            }
        });
        console.setDaemon(true);
        console.start();
    }

    private void handleClient(Socket client) {
        String peer = peer(client);
        try {
            try (BufferedReader in = new BufferedReader(
                        new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
                 PrintWriter out = new PrintWriter(
                        new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8), true)) {
                client.setSoTimeout(idleTimeoutMs);

                String line;
                while ((line = in.readLine()) != null) {
                    String response = Protocol.respond(line, name);
                    if (response == null) {
                        continue;
                    }
                    out.println(response);
                    out.flush();
                    if (out.checkError()) {
                        warn("Write failed for " + peer + "; closing.");
                        break;
                    }
                    if (response.startsWith("HEARTBEAT_OK")) {
                        heartbeatsHandled.incrementAndGet();
                    } else if (response.startsWith("ACK ")) {
                        messagesHandled.incrementAndGet();
                    }
                    info("From " + peer + ": " + line + " -> " + response);
                }
            } catch (SocketTimeoutException e) {
                info("Client " + peer + " idle timeout; closing.");
            } catch (IOException e) {
                info("Client " + peer + " disconnected: " + e.getMessage());
            }
        } finally {
            liveClients.remove(client);
            connectionPermits.release();
            closeQuietly(client);
            info("Client " + peer + " session ended.");
        }
    }

    private static String peer(Socket s) {
        return s.getInetAddress().getHostAddress() + ":" + s.getPort();
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
        }
    }

    /** Graceful shutdown: stop accepting, close clients, stop workers. */
    public synchronized void shutdown() {
        if (!running) {
            return;
        }
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }
        for (Socket s : liveClients) {
            closeQuietly(s);
        }
        if (pool != null) {
            pool.shutdown();
            try {
                if (!pool.awaitTermination(3, TimeUnit.SECONDS)) {
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        info("Server stopped.");
    }
}
