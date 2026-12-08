import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Automated failover tests. All servers bind ephemeral ports (port 0) and
 * clients are driven by calling heartbeatTick() directly, so tests are
 * fast and deterministic. Run: java -Dfailover.quiet=true -cp classes TestRunner
 */
public class FailoverTests {

    // ---------- helpers ----------

    private static FailoverConfig serverTuning() {
        return FailoverConfig.forTest(List.of(new Endpoint("127.0.0.1", 1, "DUMMY")));
    }

    private static FailoverConfig clientConfig(boolean failback, Endpoint... endpoints) {
        Properties p = new Properties();
        for (int i = 0; i < endpoints.length; i++) {
            Endpoint e = endpoints[i];
            p.setProperty("server." + i + ".host", e.host);
            p.setProperty("server." + i + ".port", String.valueOf(e.port));
            p.setProperty("server." + i + ".name", e.name);
        }
        p.setProperty("connect.timeout.ms", "400");
        p.setProperty("response.timeout.ms", "400");
        p.setProperty("heartbeat.interval.ms", "100");
        p.setProperty("max.retries", "3");
        p.setProperty("failback.enabled", String.valueOf(failback));
        p.setProperty("failback.interval.ms", "300");
        p.setProperty("server.max.connections", "50");
        p.setProperty("server.idle.timeout.ms", "30000");
        p.setProperty("server.worker.threads", "8");
        return FailoverConfig.fromProperties(p);
    }

    private static ServiceServer startServer(String name) throws Exception {
        ServiceServer s = new ServiceServer(0, name, serverTuning(), false);
        Thread t = new Thread(s::start, name + "-accept");
        t.setDaemon(true);
        t.start();
        awaitTrue(() -> s.getPort() > 0, 3000, name + " to bind");
        return s;
    }

    private static ServiceServer restartServer(String name, int port) throws Exception {
        ServiceServer s = new ServiceServer(port, name, serverTuning(), false);
        Thread t = new Thread(s::start, name + "-accept");
        t.setDaemon(true);
        t.start();
        awaitTrue(() -> s.getPort() == port, 3000, name + " rebind on " + port);
        return s;
    }

    private static void stopServer(ServiceServer s) {
        s.shutdown();
    }

    private static void awaitTrue(BooleanSupplier cond, long timeoutMs, String what) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for: " + what);
            }
            Thread.sleep(20);
        }
    }

    /** Ticks the manager until it reaches a connected state or times out. */
    private static void awaitConnected(FailoverManager fm, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!fm.isConnected()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for connection; state=" + fm.getState());
            }
            fm.heartbeatTick();
            Thread.sleep(30);
        }
    }

    /** Ticks the manager until the condition holds or times out. */
    private static void awaitCondition(FailoverManager fm, BooleanSupplier cond,
                                       long timeoutMs, String what) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting for: " + what
                        + "; state=" + fm.getState());
            }
            fm.heartbeatTick();
            Thread.sleep(30);
        }
    }

    /** Ticks until connected to an endpoint other than forbiddenPort. */
    private static void awaitConnectedToOther(FailoverManager fm, int forbiddenPort, long timeoutMs)
            throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (true) {
            fm.heartbeatTick();
            if (fm.isConnected()
                    && fm.getCurrentEndpoint() != null
                    && fm.getCurrentEndpoint().port != forbiddenPort) {
                return;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("Timed out waiting to leave port " + forbiddenPort
                        + "; state=" + fm.getState());
            }
            Thread.sleep(30);
        }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    private static Endpoint ep(ServiceServer s, String name) {
        return new Endpoint("127.0.0.1", s.getPort(), name);
    }

    // ---------- fake servers for failure injection ----------

    /** Accepts connections but never sends a single byte. */
    static class SilentServer implements AutoCloseable {
        final ServerSocket ss;
        final Thread thread;
        volatile boolean running = true;

        SilentServer() throws IOException {
            ss = new ServerSocket(0);
            thread = new Thread(() -> {
                while (running) {
                    try {
                        Socket s = ss.accept();
                        // Hold the socket open, read and discard, never reply.
                        new Thread(() -> {
                            try {
                                BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream()));
                                while (r.readLine() != null) { /* swallow */ }
                            } catch (IOException ignored) { }
                        }).start();
                    } catch (IOException e) {
                        if (running) { /* accept error */ }
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        int port() { return ss.getLocalPort(); }

        public void close() {
            running = false;
            try { ss.close(); } catch (IOException ignored) { }
        }
    }

    /** Accepts a connection and immediately closes it (connection reset). */
    static class CloseServer implements AutoCloseable {
        final ServerSocket ss;
        final Thread thread;
        volatile boolean running = true;

        CloseServer() throws IOException {
            ss = new ServerSocket(0);
            thread = new Thread(() -> {
                while (running) {
                    try {
                        Socket s = ss.accept();
                        s.close();
                    } catch (IOException e) {
                        if (running) { /* accept error */ }
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        int port() { return ss.getLocalPort(); }

        public void close() {
            running = false;
            try { ss.close(); } catch (IOException ignored) { }
        }
    }

    /**
     * Answers the first heartbeat on each connection correctly, then replies
     * to every later heartbeat with a wrong sequence number.
     */
    static class BadHeartbeatServer implements AutoCloseable {
        final ServerSocket ss;
        final Thread thread;
        volatile boolean running = true;

        BadHeartbeatServer() throws IOException {
            ss = new ServerSocket(0);
            thread = new Thread(() -> {
                while (running) {
                    try {
                        Socket s = ss.accept();
                        Thread h = new Thread(() -> handle(s));
                        h.setDaemon(true);
                        h.start();
                    } catch (IOException e) {
                        if (running) { /* accept error */ }
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        private void handle(Socket s) {
            try {
                BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream()));
                PrintWriter w = new PrintWriter(s.getOutputStream(), true);
                int heartbeats = 0;
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("HEARTBEAT")) {
                        heartbeats++;
                        if (heartbeats == 1) {
                            // Correct reply to the handshake heartbeat.
                            String seq = line.substring("HEARTBEAT".length()).trim();
                            w.println("HEARTBEAT_OK FAKE " + seq);
                        } else {
                            w.println("HEARTBEAT_OK FAKE 999999"); // wrong seq
                        }
                    } else if (line.startsWith("MSG ")) {
                        w.println("ACK 1 FAKE ok");
                    } else {
                        w.println("ERR unknown command");
                    }
                    w.flush();
                }
            } catch (IOException ignored) {
            } finally {
                try { s.close(); } catch (IOException ignored) { }
            }
        }

        int port() { return ss.getLocalPort(); }

        public void close() {
            running = false;
            try { ss.close(); } catch (IOException ignored) { }
        }
    }

    /**
     * Primary that can be switched between GOOD (correct heartbeat replies),
     * BAD (wrong sequence numbers) and PROBE (exactly one good connection,
     * then bad) modes. Used to simulate a primary that passes its health
     * probe but dies before the failback connection is established.
     */
    static class FlakyPrimaryServer implements AutoCloseable {
        static final int MODE_GOOD = 0, MODE_BAD = 1, MODE_PROBE = 2;
        final ServerSocket ss;
        final Thread thread;
        volatile boolean running = true;
        volatile int mode = MODE_BAD;
        private volatile boolean probeConnUsed = false;

        FlakyPrimaryServer() throws IOException {
            ss = new ServerSocket(0);
            thread = new Thread(() -> {
                while (running) {
                    try {
                        Socket s = ss.accept();
                        // In PROBE mode exactly one connection (the first
                        // accepted after the mode switch) is allowed to
                        // answer correctly; all others are bad.
                        boolean probeCandidate = (mode == MODE_PROBE && !probeConnUsed);
                        if (probeCandidate) {
                            probeConnUsed = true;
                        }
                        Thread h = new Thread(() -> handle(s, probeCandidate));
                        h.setDaemon(true);
                        h.start();
                    } catch (IOException e) {
                        if (running) { /* accept error */ }
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        void setMode(int m) {
            mode = m;
            if (m == MODE_PROBE) {
                probeConnUsed = false;
            }
        }

        private void handle(Socket s, boolean probeCandidate) {
            boolean probeConsumed = false;
            try {
                BufferedReader r = new BufferedReader(
                        new InputStreamReader(s.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
                PrintWriter w = new PrintWriter(
                        new OutputStreamWriter(s.getOutputStream(), java.nio.charset.StandardCharsets.UTF_8), true);
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("HEARTBEAT")) {
                        // Mode is evaluated per message so runtime switches
                        // affect already-connected clients.
                        boolean good = (mode == MODE_GOOD)
                                || (probeCandidate && !probeConsumed);
                        if (probeCandidate) {
                            probeConsumed = true;
                        }
                        if (good) {
                            String seq = line.substring("HEARTBEAT".length()).trim();
                            w.println("HEARTBEAT_OK FAKE " + seq);
                        } else {
                            w.println("HEARTBEAT_OK FAKE 999999");
                        }
                    } else if (line.startsWith("MSG ")) {
                        String rest = line.substring(4);
                        int sp = rest.indexOf(' ');
                        String id = sp < 0 ? rest : rest.substring(0, sp);
                        String payload = sp < 0 ? "" : rest.substring(sp + 1);
                        w.println("ACK " + id + " FAKE " + payload);
                    } else {
                        w.println("ERR unknown command");
                    }
                    w.flush();
                }
            } catch (IOException ignored) {
            } finally {
                try { s.close(); } catch (IOException ignored) { }
            }
        }

        int port() { return ss.getLocalPort(); }

        public void close() {
            running = false;
            try { ss.close(); } catch (IOException ignored) { }
        }
    }

    /**
     * Server that answers heartbeats immediately but delays MSG responses:
     * first emits a garbage line, then the real ACK after a configurable
     * delay. Used to verify strict response deadlines.
     */
    static class DelayedAckServer implements AutoCloseable {
        final ServerSocket ss;
        final Thread thread;
        final long garbageDelayMs;
        final long ackDelayMs;
        volatile boolean running = true;

        DelayedAckServer(long garbageDelayMs, long ackDelayMs) throws IOException {
            this.garbageDelayMs = garbageDelayMs;
            this.ackDelayMs = ackDelayMs;
            ss = new ServerSocket(0);
            thread = new Thread(() -> {
                while (running) {
                    try {
                        Socket s = ss.accept();
                        Thread h = new Thread(() -> handle(s));
                        h.setDaemon(true);
                        h.start();
                    } catch (IOException e) {
                        if (running) { /* accept error */ }
                    }
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        private void handle(Socket s) {
            try {
                BufferedReader r = new BufferedReader(
                        new InputStreamReader(s.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
                PrintWriter w = new PrintWriter(
                        new OutputStreamWriter(s.getOutputStream(), java.nio.charset.StandardCharsets.UTF_8), true);
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("HEARTBEAT")) {
                        String seq = line.substring("HEARTBEAT".length()).trim();
                        w.println("HEARTBEAT_OK SLOW " + seq);
                        w.flush();
                    } else if (line.startsWith("MSG ")) {
                        String rest = line.substring(4);
                        int sp = rest.indexOf(' ');
                        final String id = sp < 0 ? rest : rest.substring(0, sp);
                        final String payload = sp < 0 ? "" : rest.substring(sp + 1);
                        Thread responder = new Thread(() -> {
                            try {
                                if (garbageDelayMs >= 0) {
                                    Thread.sleep(garbageDelayMs);
                                    w.println("GARBAGE unexpected line");
                                    w.flush();
                                }
                                Thread.sleep(ackDelayMs);
                                w.println("ACK " + id + " SLOW " + payload);
                                w.flush();
                            } catch (InterruptedException ignored) {
                            }
                        });
                        responder.setDaemon(true);
                        responder.start();
                    }
                }
            } catch (IOException ignored) {
            } finally {
                try { s.close(); } catch (IOException ignored) { }
            }
        }

        int port() { return ss.getLocalPort(); }

        public void close() {
            running = false;
            try { ss.close(); } catch (IOException ignored) { }
        }
    }

    // ---------- tests ----------

    public static void register() {
        TestRunner.add("01 normal primary operation", FailoverTests::t01);
        TestRunner.add("02 primary server failure -> failover", FailoverTests::t02);
        TestRunner.add("03 backup activation verified", FailoverTests::t03);
        TestRunner.add("04 backup failure -> next backup", FailoverTests::t04);
        TestRunner.add("05 both servers unavailable", FailoverTests::t05);
        TestRunner.add("06 primary recovery, no failback by default", FailoverTests::t06);
        TestRunner.add("07 backup recovery after full outage", FailoverTests::t07);
        TestRunner.add("08 invalid heartbeat responses detected", FailoverTests::t08);
        TestRunner.add("09 connection timeout handled", FailoverTests::t09);
        TestRunner.add("10 connection reset handled", FailoverTests::t10);
        TestRunner.add("11 concurrent user messages", FailoverTests::t11);
        TestRunner.add("12 repeated failover events", FailoverTests::t12);
        TestRunner.add("13 shutdown during failover", FailoverTests::t13);
        TestRunner.add("14 server shutdown during communication", FailoverTests::t14);
        TestRunner.add("15 failback to recovered primary (opt-in)", FailoverTests::t15);
        TestRunner.add("16 safe failback: probe ok, connect fails -> stay on backup", FailoverTests::t16);
        TestRunner.add("17 strict response deadline across stale replies", FailoverTests::t17);
        TestRunner.add("18 UTF-8 payloads and newline rejection", FailoverTests::t18);
        TestRunner.add("19 configuration validation fails fast", FailoverTests::t19);
        TestRunner.add("20 server lifecycle races (shutdown init/active)", FailoverTests::t20);
        TestRunner.add("21 outage metrics consistency from initial failure", FailoverTests::t21);
        TestRunner.add("22 payload preservation: spaces, empty, unicode", FailoverTests::t22);
        TestRunner.add("23 boolean config validation", FailoverTests::t23);
        TestRunner.add("24 failback timing metrics", FailoverTests::t24);
        TestRunner.add("25 interactive client dispatch: empty/space payloads + commands", FailoverTests::t25);
    }

    static void t01() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");
            check(fm.getState() == ConnectionState.CONNECTED_PRIMARY, "state=" + fm.getState());

            Protocol.AckResult ack = fm.sendMessage("hello");
            check(ack != null, "sendMessage returned null");
            check(ack.payload.equals("hello"), "payload=" + ack.payload);
            check(ack.serverName.equals("PRIMARY"), "serverName=" + ack.serverName);

            fm.heartbeatTick();
            check(fm.isConnected(), "lost connection after heartbeat");
            fm.shutdown();
        } finally {
            stopServer(p); stopServer(b);
        }
        System.out.println("  [t01] PASS detail: ACK from PRIMARY, heartbeat stable");
    }

    static void t02() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");
            check(fm.sendMessage("before-failure") != null, "pre-failure send failed");

            stopServer(p);
            awaitConnectedToOther(fm, p.getPort(), 10000);

            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());
            check(fm.getCurrentEndpoint().port == b.getPort(), "not on backup port");
            Protocol.AckResult ack = fm.sendMessage("after-failure");
            check(ack != null && ack.serverName.equals("BACKUP-1"), "post-failover send failed");
            check(fm.getMetrics().detectionSamples() >= 1, "no detection metric recorded");
            check(fm.getMetrics().failoverSamples() >= 1, "no failover metric recorded");
            check(fm.getMetrics().interruptionSamples() >= 1, "no interruption metric recorded");
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    static void t03() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();

            stopServer(p);
            awaitConnectedToOther(fm, p.getPort(), 10000);

            // Drive real application traffic over the backup connection.
            Protocol.AckResult ack = fm.sendMessage("verify-backup");
            check(ack != null && ack.serverName.equals("BACKUP-1"), "send on backup failed");
            fm.heartbeatTick();
            check(fm.getMetrics().heartbeatsOkCount() > 0, "heartbeat not succeeding on backup");

            // Backup must actually be serving: server-side counters prove it.
            check(b.messagesHandled() >= 1, "backup handled no app messages");
            check(b.heartbeatsHandled() >= 1, "backup handled no heartbeats");
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    static void t04() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b1 = startServer("BACKUP-1");
        ServiceServer b2 = startServer("BACKUP-2");
        ServiceServer[] servers = {p, b1, b2};
        try {
            FailoverConfig cfg = clientConfig(false,
                    ep(p, "PRIMARY"), ep(b1, "BACKUP-1"), ep(b2, "BACKUP-2"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");
            check(fm.getState() == ConnectionState.CONNECTED_PRIMARY, "state=" + fm.getState());

            stopServer(p);
            awaitConnectedToOther(fm, p.getPort(), 10000);
            check(fm.getCurrentEndpoint().port == b1.getPort(), "expected BACKUP-1, got "
                    + fm.getCurrentEndpoint());

            stopServer(b1);
            awaitConnectedToOther(fm, b1.getPort(), 10000);
            check(fm.getCurrentEndpoint().port == b2.getPort(), "expected BACKUP-2, got "
                    + fm.getCurrentEndpoint());
            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());
            Protocol.AckResult ack = fm.sendMessage("on-backup-2");
            check(ack != null && ack.serverName.equals("BACKUP-2"), "send on backup-2 failed");
            fm.shutdown();
        } finally {
            for (ServiceServer s : servers) { stopServer(s); }
        }
    }

    static void t05() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");

            stopServer(p);
            stopServer(b);
            awaitCondition(fm, () -> fm.getState() == ConnectionState.SERVICE_UNAVAILABLE,
                    20000, "SERVICE_UNAVAILABLE");

            // Client must not crash; messages are rejected; retries continue.
            check(fm.sendMessage("should-fail") == null, "send unexpectedly succeeded");
            for (int i = 0; i < 3; i++) {
                fm.heartbeatTick();
                check(fm.getState() == ConnectionState.SERVICE_UNAVAILABLE
                        || fm.getState() == ConnectionState.CONNECTING,
                        "unexpected state " + fm.getState());
            }
            check(fm.getMetrics().appFailed() >= 1, "failed app request not counted");
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    static void t06() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        int pPort = p.getPort();
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();
            stopServer(p);
            awaitConnectedToOther(fm, pPort, 10000);
            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());

            // Restart primary; failback disabled -> client must STAY on backup.
            ServiceServer p2 = restartServer("PRIMARY", pPort);
            try {
                for (int i = 0; i < 5; i++) {
                    fm.heartbeatTick();
                    Thread.sleep(50);
                }
                check(fm.getState() == ConnectionState.CONNECTED_BACKUP,
                        "client unexpectedly left backup: " + fm.getState());
                Protocol.AckResult ack = fm.sendMessage("still-on-backup");
                check(ack != null && ack.serverName.equals("BACKUP-1"),
                        "expected BACKUP-1, got " + (ack == null ? "null" : ack.serverName));

                // Now kill the backup: client should recover onto the primary.
                stopServer(b);
                awaitConnectedToOther(fm, b.getPort(), 10000);
                check(fm.getState() == ConnectionState.CONNECTED_PRIMARY, "state=" + fm.getState());
                ack = fm.sendMessage("back-on-primary");
                check(ack != null && ack.serverName.equals("PRIMARY"), "send on primary failed");
            } finally {
                stopServer(p2);
            }
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    static void t07() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        int bPort = b.getPort();
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();

            stopServer(p);
            stopServer(b);
            awaitCondition(fm, () -> fm.getState() == ConnectionState.SERVICE_UNAVAILABLE,
                    20000, "SERVICE_UNAVAILABLE");

            // Restart backup only -> client must recover onto it.
            ServiceServer b2 = restartServer("BACKUP-1", bPort);
            try {
                awaitConnected(fm, 15000);
                check(fm.getCurrentEndpoint().port == bPort, "recovered to wrong endpoint");
                Protocol.AckResult ack = fm.sendMessage("recovered");
                check(ack != null, "send after recovery failed");
                check(fm.getMetrics().recoverySamples() >= 1, "no recovery metric");

                // Restart primary too -> service stays healthy (any endpoint ok).
                ServiceServer p2 = restartServer("PRIMARY", p.getPort());
                try {
                    for (int i = 0; i < 3; i++) { fm.heartbeatTick(); Thread.sleep(50); }
                    check(fm.isConnected(), "lost connection after both restarted");
                    check(fm.sendMessage("still-alive") != null, "send failed after both up");
                } finally {
                    stopServer(p2);
                }
            } finally {
                stopServer(b2);
            }
            fm.shutdown();
        } finally {
            stopServer(p);
        }
    }

    static void t08() throws Exception {
        BadHeartbeatServer bad = new BadHeartbeatServer();
        ServiceServer b = startServer("BACKUP-1");
        try {
            Endpoint badEp = new Endpoint("127.0.0.1", bad.port(), "BAD");
            FailoverConfig cfg = clientConfig(false, badEp, ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            // Handshake heartbeat is correct; subsequent heartbeats get wrong seq.
            check(fm.start(), "initial connect failed");
            check(fm.getState() == ConnectionState.CONNECTED_PRIMARY,
                    "expected CONNECTED_PRIMARY (index 0), got " + fm.getState());

            awaitConnectedToOther(fm, bad.port(), 15000);
            check(fm.getCurrentEndpoint().port == b.getPort(), "did not fail over to backup");
            check(fm.getMetrics().heartbeatsFailedCount() >= 3,
                    "invalid heartbeats not counted as failures");
            fm.shutdown();
        } finally {
            bad.close();
            stopServer(b);
        }
    }

    static void t09() throws Exception {
        SilentServer silent = new SilentServer();
        ServiceServer b = startServer("BACKUP-1");
        try {
            Endpoint silentEp = new Endpoint("127.0.0.1", silent.port(), "SILENT");
            FailoverConfig cfg = clientConfig(false, silentEp, ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            // start() must skip the silent endpoint (handshake timeout) and
            // connect to the backup.
            check(fm.start(), "start failed");
            check(fm.getCurrentEndpoint().port == b.getPort(),
                    "connected to silent endpoint: " + fm.getCurrentEndpoint());
            check(fm.getMetrics().handshakeSamples() >= 1, "no handshake sample");
            check(fm.getMetrics().connectSamples() >= 2, "expected >=2 connect attempts");
            fm.shutdown();
        } finally {
            silent.close();
            stopServer(b);
        }
    }

    static void t10() throws Exception {
        CloseServer closer = new CloseServer();
        ServiceServer b = startServer("BACKUP-1");
        try {
            Endpoint closeEp = new Endpoint("127.0.0.1", closer.port(), "CLOSER");
            FailoverConfig cfg = clientConfig(false, closeEp, ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "start failed");
            check(fm.getCurrentEndpoint().port == b.getPort(),
                    "connected to reset endpoint: " + fm.getCurrentEndpoint());
            fm.shutdown();
        } finally {
            closer.close();
            stopServer(b);
        }
    }

    static void t11() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");

            int threads = 8, perThread = 10;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            List<String> failures = new CopyOnWriteArrayList<>();
            AtomicInteger ok = new AtomicInteger();

            for (int t = 0; t < threads; t++) {
                final int tid = t;
                Thread th = new Thread(() -> {
                    ready.countDown();
                    try { go.await(); } catch (InterruptedException e) { return; }
                    for (int i = 0; i < perThread; i++) {
                        Protocol.AckResult ack = fm.sendMessage("m" + tid + "-" + i);
                        if (ack == null) {
                            failures.add("t" + tid + "-" + i);
                        } else if (!ack.payload.equals("m" + tid + "-" + i)) {
                            failures.add("corrupt:" + ack.payload);
                        } else {
                            ok.incrementAndGet();
                        }
                    }
                    done.countDown();
                });
                th.setDaemon(true);
                th.start();
            }
            ready.await();
            go.countDown();
            check(done.await(30, TimeUnit.SECONDS), "concurrent sends did not finish");
            check(failures.isEmpty(), "concurrent failures: " + failures.subList(0, Math.min(5, failures.size())));
            check(ok.get() == threads * perThread, "ok=" + ok.get());
            check(fm.getMetrics().appOk() == threads * perThread, "appOk=" + fm.getMetrics().appOk());
            fm.shutdown();
        } finally {
            stopServer(p);
        }
    }

    static void t12() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        int pPort = p.getPort(), bPort = b.getPort();
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();

            // Round 1: kill primary -> backup.
            stopServer(p);
            awaitConnectedToOther(fm, pPort, 10000);
            check(fm.getCurrentEndpoint().port == bPort, "round1 not on backup");
            check(fm.sendMessage("r1") != null, "round1 send failed");

            // Round 2: restart primary, kill backup -> primary.
            ServiceServer p2 = restartServer("PRIMARY", pPort);
            stopServer(b);
            awaitConnectedToOther(fm, bPort, 10000);
            check(fm.getCurrentEndpoint().port == pPort, "round2 not on primary");
            check(fm.sendMessage("r2") != null, "round2 send failed");

            // Round 3: kill primary again -> backup (restart it first).
            ServiceServer b2 = restartServer("BACKUP-1", bPort);
            stopServer(p2);
            awaitConnectedToOther(fm, pPort, 10000);
            check(fm.getCurrentEndpoint().port == bPort, "round3 not on backup");
            check(fm.sendMessage("r3") != null, "round3 send failed");

            check(fm.getMetrics().failoverSamples() >= 3, "expected >=3 failovers, got "
                    + fm.getMetrics().failoverSamples());
            stopServer(b2);
            fm.shutdown();
        } finally {
            stopServer(p); stopServer(b);
        }
    }

    static void t13() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();
            stopServer(p); // trigger failover path

            Thread ticker = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        fm.heartbeatTick();
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
            ticker.setDaemon(true);
            ticker.start();

            Thread.sleep(200); // let failover begin
            long t0 = System.nanoTime();
            fm.shutdown();    // must not deadlock or hang
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            ticker.interrupt();
            ticker.join(3000);
            check(!ticker.isAlive(), "heartbeat thread did not stop after shutdown");
            check(elapsedMs < 5000, "shutdown took too long: " + elapsedMs + " ms");
            check(fm.getState() == ConnectionState.DISCONNECTED, "state=" + fm.getState());
        } finally {
            stopServer(b);
        }
    }

    static void t14() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();
            check(fm.sendMessage("active") != null, "pre-shutdown send failed");

            // Graceful server shutdown closes the client connection mid-session.
            stopServer(p);
            awaitConnectedToOther(fm, p.getPort(), 10000);
            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());
            Protocol.AckResult ack = fm.sendMessage("post-shutdown");
            check(ack != null && ack.serverName.equals("BACKUP-1"), "send after server shutdown failed");
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    static void t15() throws Exception {
        // Opt-in failback: client on backup returns to primary once healthy.
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        int pPort = p.getPort();
        try {
            FailoverConfig cfg = clientConfig(true, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            fm.start();
            stopServer(p);
            awaitConnectedToOther(fm, pPort, 10000);
            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());

            ServiceServer p2 = restartServer("PRIMARY", pPort);
            try {
                // Failback probe interval is 300ms; allow several ticks.
                awaitCondition(fm, () -> fm.getState() == ConnectionState.CONNECTED_PRIMARY,
                        20000, "failback to primary");
                Protocol.AckResult ack = fm.sendMessage("after-failback");
                check(ack != null && ack.serverName.equals("PRIMARY"), "send after failback failed");
            } finally {
                stopServer(p2);
            }
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    // ---------- regression tests for the six reliability fixes ----------

    /**
     * Safe failback: the primary passes its health probe but becomes
     * unavailable before the replacement connection is validated. The
     * client must remain CONNECTED_BACKUP and the backup must stay usable.
     */
    static void t16() throws Exception {
        FlakyPrimaryServer flaky = new FlakyPrimaryServer();
        ServiceServer b = startServer("BACKUP-1");
        try {
            flaky.setMode(FlakyPrimaryServer.MODE_GOOD);
            Endpoint flakyEp = new Endpoint("127.0.0.1", flaky.port(), "FLAKY");
            FailoverConfig cfg = clientConfig(true, flakyEp, ep(b, "BACKUP-1"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");
            check(fm.getState() == ConnectionState.CONNECTED_PRIMARY, "state=" + fm.getState());

            // Primary goes bad -> failover to backup.
            flaky.setMode(FlakyPrimaryServer.MODE_BAD);
            awaitConnectedToOther(fm, flaky.port(), 15000);
            check(fm.getState() == ConnectionState.CONNECTED_BACKUP, "state=" + fm.getState());
            long failoversAfterOutage = fm.getMetrics().failoverSamples();
            long interruptionsAfterOutage = fm.getMetrics().interruptionSamples();

            // Primary now answers exactly ONE connection (the probe) then
            // turns bad again: the probe succeeds but the replacement
            // connection handshake fails.
            flaky.setMode(FlakyPrimaryServer.MODE_PROBE);

            // Let several failback intervals elapse.
            long deadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < deadline) {
                fm.heartbeatTick();
                Thread.sleep(100);
            }

            check(fm.getState() == ConnectionState.CONNECTED_BACKUP,
                    "client left backup after failed failback: " + fm.getState());
            check(fm.getCurrentEndpoint().port == b.getPort(), "wrong endpoint");

            // Backup must still be fully usable.
            Protocol.AckResult ack = fm.sendMessage("backup-still-works");
            check(ack != null && ack.serverName.equals("BACKUP-1"), "backup unusable after failed failback");

            // Failed failback must not fabricate failover/interruption metrics.
            check(fm.getMetrics().failoverSamples() == failoversAfterOutage,
                    "failed failback recorded a failover metric");
            check(fm.getMetrics().interruptionSamples() == interruptionsAfterOutage,
                    "failed failback recorded an interruption metric");
            fm.shutdown();
        } finally {
            flaky.close();
            stopServer(b);
        }
    }

    /**
     * Strict response deadline: a stale/garbage line arriving mid-exchange
     * must not extend the overall request deadline.
     */
    static void t17() throws Exception {
        // Case A: garbage at 250ms, ACK at 600ms, timeout 400ms -> must FAIL.
        DelayedAckServer slow = new DelayedAckServer(250, 350);
        try {
            FailoverConfig cfg1 = clientConfig(false, new Endpoint("127.0.0.1", slow.port(), "SLOW"));
            FailoverManager fm = new FailoverManager(cfg1, new Metrics());
            check(fm.start(), "start failed");
            long t0 = System.nanoTime();
            Protocol.AckResult ack = fm.sendMessage("deadline-test");
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
            check(ack == null, "late ACK was accepted past the deadline");
            check(elapsedMs < 3000, "request took too long: " + elapsedMs + " ms");
            check(fm.getMetrics().appFailed() >= 1, "failed request not counted");
            fm.shutdown();
        } finally {
            slow.close();
        }

        // Case B: garbage immediately, ACK after 80ms -> must SUCCEED
        // (stale line discarded, valid ACK matched within deadline).
        DelayedAckServer fast = new DelayedAckServer(0, 80);
        try {
            FailoverConfig cfg = clientConfig(false, new Endpoint("127.0.0.1", fast.port(), "FAST"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "start failed");
            Protocol.AckResult ack = fm.sendMessage("stale-then-ack");
            check(ack != null, "valid ACK after stale line was rejected");
            check(ack.payload.equals("stale-then-ack"), "payload=" + ack.payload);
            fm.shutdown();
        } finally {
            fast.close();
        }
    }

    /** UTF-8 round-trip and CR/LF payload rejection. */
    static void t18() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");

            String unicode = "héllo →  ✓";
            Protocol.AckResult ack = fm.sendMessage(unicode);
            check(ack != null, "unicode send failed");
            check(ack.payload.equals(unicode), "payload corrupted: " + ack.payload);

            boolean threw = false;
            try {
                fm.sendMessage("bad\npayload");
            } catch (IllegalArgumentException e) {
                threw = true;
            }
            check(threw, "newline payload not rejected");
            threw = false;
            try {
                fm.sendMessage("bad\rpayload");
            } catch (IllegalArgumentException e) {
                threw = true;
            }
            check(threw, "CR payload not rejected");

            check(fm.getMetrics().appOk() == 1, "appOk=" + fm.getMetrics().appOk());
            fm.shutdown();
        } finally {
            stopServer(p);
        }
    }

    /** Configuration validation must fail fast with property-specific errors. */
    static void t19() {
        String[][] badConfigs = {
            {"server.0.port", "0"},
            {"server.0.port", "70000"},
            {"server.0.port", "abc"},
            {"server.0.host", "   "},
            {"max.retries", "0"},
            {"heartbeat.interval.ms", "-5"},
            {"connect.timeout.ms", "0"},
            {"response.timeout.ms", "-1"},
            {"server.worker.threads", "0"},
            {"server.max.connections", "-3"},
            {"server.idle.timeout.ms", "0"},
        };
        for (String[] kv : badConfigs) {
            Properties p = new Properties();
            p.setProperty("server.0.host", "127.0.0.1");
            p.setProperty("server.0.port", "5000");
            p.setProperty(kv[0], kv[1]);
            try {
                FailoverConfig.fromProperties(p);
                throw new AssertionError("config accepted invalid " + kv[0] + "=" + kv[1]);
            } catch (IllegalArgumentException e) {
                check(e.getMessage() != null && e.getMessage().contains(kv[0]),
                        "error message missing key for " + kv[0] + ": " + e.getMessage());
            }
        }

        // Endpoint index gap: server.2 defined without server.1.
        Properties gap = new Properties();
        gap.setProperty("server.0.port", "5000");
        gap.setProperty("server.2.port", "6002");
        try {
            FailoverConfig.fromProperties(gap);
            throw new AssertionError("endpoint gap accepted");
        } catch (IllegalArgumentException e) {
            check(e.getMessage().contains("gap"), "gap error message: " + e.getMessage());
        }

        // A sane config still loads.
        Properties ok = new Properties();
        ok.setProperty("server.0.port", "5000");
        ok.setProperty("server.1.port", "6000");
        ok.setProperty("max.retries", "5");
        FailoverConfig cfg = FailoverConfig.fromProperties(ok);
        check(cfg.endpoints.size() == 2, "endpoints=" + cfg.endpoints.size());
        check(cfg.maxRetries == 5, "maxRetries=" + cfg.maxRetries);
    }

    /** Server shutdown during initialization and during active service. */
    static void t20() throws Exception {
        // (a) shutdown() before/during start() must not leak or hang.
        ServiceServer early = new ServiceServer(0, "EARLY", serverTuning(), false);
        early.shutdown();
        Thread t = new Thread(early::start, "early-start");
        t.setDaemon(true);
        t.start();
        t.join(3000);
        check(!t.isAlive(), "start() did not return after shutdown-during-init");

        // (b) graceful shutdown with an active client connection.
        ServiceServer s = startServer("PRIMARY");
        Socket client = new Socket("127.0.0.1", s.getPort());
        client.setSoTimeout(3000);
        PrintWriter w = new PrintWriter(
                new OutputStreamWriter(client.getOutputStream(), java.nio.charset.StandardCharsets.UTF_8), true);
        BufferedReader r = new BufferedReader(
                new InputStreamReader(client.getInputStream(), java.nio.charset.StandardCharsets.UTF_8));
        w.println("HEARTBEAT 1");
        w.flush();
        check(r.readLine() != null, "no heartbeat reply before shutdown");

        long t0 = System.nanoTime();
        s.shutdown();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        check(elapsedMs < 5000, "shutdown took too long: " + elapsedMs + " ms");
        // The live client socket must have been closed by shutdown
        // (EOF or reset are both acceptable proofs).
        boolean closed;
        try {
            closed = (r.read() == -1);
        } catch (IOException expected) {
            closed = true;
        }
        check(closed, "client socket still open after server shutdown");
        client.close();
    }

    /**
     * Outage metrics when the client starts with NO reachable server and
     * later recovers: interruption, unavailable-time and recovery must all
     * be recorded consistently.
     */
    static void t21() throws Exception {
        // Two currently-unused ports -> every endpoint dead at start.
        int deadPort1 = freePort();
        int deadPort2 = freePort();
        check(deadPort1 != deadPort2, "free ports collided");

        FailoverConfig cfg = clientConfig(false,
                new Endpoint("127.0.0.1", deadPort1, "DEAD-1"),
                new Endpoint("127.0.0.1", deadPort2, "DEAD-2"));
        FailoverManager fm = new FailoverManager(cfg, new Metrics());
        try {
            check(!fm.start(), "start unexpectedly succeeded");
            check(fm.getState() == ConnectionState.SERVICE_UNAVAILABLE,
                    "state=" + fm.getState());

            // Repeated failed reconnect attempts must keep timestamps stable.
            for (int i = 0; i < 3; i++) {
                fm.heartbeatTick();
                Thread.sleep(50);
            }
            check(fm.getState() == ConnectionState.SERVICE_UNAVAILABLE, "state=" + fm.getState());

            // Bring one endpoint up -> recovery should succeed.
            ServiceServer b = restartServer("BACKUP-2", deadPort2);
            try {
                awaitConnected(fm, 15000);
                check(fm.isConnected(), "did not recover");
                check(fm.getMetrics().interruptionSamples() >= 1, "no interruption metric");
                check(fm.getMetrics().recoverySamples() >= 1, "no recovery metric");
                check(fm.getMetrics().unavailableSamples() >= 1, "no unavailable metric");
                check(fm.getMetrics().availabilityPercent() < 100.0,
                        "availability should reflect observed outage");
                check(fm.sendMessage("recovered") != null, "send after recovery failed");
            } finally {
                stopServer(b);
            }
            fm.shutdown();
        } finally {
            fm.shutdown();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    // ---------- final-correction regression tests ----------

    /**
     * Payloads must round-trip byte-for-byte: leading/trailing spaces,
     * empty payloads and Unicode. Exercises both Protocol.respond()/
     * parseAck() directly and the full client->server path.
     */
    static void t22() throws Exception {
        // Direct protocol checks.
        String ackLine = Protocol.respond("MSG 7   spaced out  ", "S");
        Protocol.AckResult direct = Protocol.parseAck(ackLine, 7);
        check(direct != null, "direct parseAck failed");
        check(direct.payload.equals("  spaced out  "),
                "payload not preserved: '" + direct.payload + "'");
        check(direct.serverName.equals("S"), "serverName=" + direct.serverName);

        String emptyAck = Protocol.respond("MSG 8 ", "S");
        Protocol.AckResult empty = Protocol.parseAck(emptyAck, 8);
        check(empty != null && empty.payload.equals(""),
                "empty payload round-trip failed: " + (empty == null ? "null" : "'" + empty.payload + "'"));

        ServiceServer p = startServer("PRIMARY");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            check(fm.start(), "initial connect failed");

            String[] payloads = {
                "  leading spaces",
                "trailing spaces  ",
                "  both ends  ",
                "",
                "   ",
                "héllo →  wörld ✓  ",
                "tab\there",
            };
            for (String payload : payloads) {
                Protocol.AckResult ack = fm.sendMessage(payload);
                check(ack != null, "send failed for payload '" + payload + "'");
                check(ack.payload.equals(payload),
                        "payload corrupted: sent '" + payload + "' got '" + ack.payload + "'");
            }
            fm.shutdown();
        } finally {
            stopServer(p);
        }
    }

    /** failback.enabled accepts only true/false (case-insensitive). */
    static void t23() {
        for (String v : new String[]{"true", "false", "TRUE", "False", "TrUe"}) {
            Properties p = new Properties();
            p.setProperty("server.0.port", "5000");
            p.setProperty("failback.enabled", v);
            FailoverConfig cfg = FailoverConfig.fromProperties(p);
            check(cfg.failbackEnabled == Boolean.parseBoolean(v.toLowerCase()),
                    "failback.enabled=" + v + " parsed wrong");
        }
        for (String v : new String[]{"yes", "1", "on", "", "enabled", "2"}) {
            Properties p = new Properties();
            p.setProperty("server.0.port", "5000");
            p.setProperty("failback.enabled", v);
            try {
                FailoverConfig.fromProperties(p);
                throw new AssertionError("failback.enabled=" + v + " accepted");
            } catch (IllegalArgumentException e) {
                check(e.getMessage() != null && e.getMessage().contains("failback.enabled"),
                        "error missing property name: " + e.getMessage());
            }
        }
    }

    /**
     * Failback timing: the total must span probe -> validated install and
     * must exceed the separately-recorded connect+handshake of the
     * replacement connection (i.e. it is not just socket-swap time).
     */
    static void t24() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        ServiceServer b = startServer("BACKUP-1");
        int pPort = p.getPort();
        try {
            FailoverConfig cfg = clientConfig(true, ep(p, "PRIMARY"), ep(b, "BACKUP-1"));
            Metrics metrics = new Metrics();
            FailoverManager fm = new FailoverManager(cfg, metrics);
            fm.start();
            stopServer(p);
            awaitConnectedToOther(fm, pPort, 10000);
            check(metrics.failoverSamples() == 1, "failoverSamples=" + metrics.failoverSamples());

            ServiceServer p2 = restartServer("PRIMARY", pPort);
            try {
                awaitCondition(fm, () -> fm.getState() == ConnectionState.CONNECTED_PRIMARY,
                        20000, "failback to primary");
            } finally {
                stopServer(p2);
            }

            check(metrics.failbackSamples() == 1,
                    "failbackSamples=" + metrics.failbackSamples());
            double failbackMs = metrics.failbackLastMillis();
            check(failbackMs > 0, "failback time not recorded");
            // Total includes the probe round-trip plus connect+handshake,
            // so it must exceed the replacement handshake alone.
            check(failbackMs > metrics.handshakeLastMillis(),
                    "failback time (" + failbackMs + ") <= handshake ("
                            + metrics.handshakeLastMillis() + ") - swap-only bug?");
            // Failback must not be double-counted as a failover event.
            check(metrics.failoverSamples() == 1,
                    "failback inflated failoverSamples=" + metrics.failoverSamples());
            fm.shutdown();
        } finally {
            stopServer(b);
        }
    }

    /**
     * Client.dispatchLine: empty and whitespace-only input must be sent as
     * payloads (not skipped, not treated as commands); commands are still
     * recognized on the trimmed text.
     */
    static void t25() throws Exception {
        ServiceServer p = startServer("PRIMARY");
        try {
            FailoverConfig cfg = clientConfig(false, ep(p, "PRIMARY"));
            FailoverManager fm = new FailoverManager(cfg, new Metrics());
            Metrics consoleMetrics = new Metrics();
            check(fm.start(), "initial connect failed");

            // Capture stdout to verify echoed payloads verbatim.
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            PrintStream oldOut = System.out;
            System.setOut(new PrintStream(buf, true, "UTF-8"));
            boolean quit;
            try {
                check(!Client.dispatchLine("", fm, consoleMetrics), "empty line -> quit?");
                check(!Client.dispatchLine("   ", fm, consoleMetrics), "spaces line -> quit?");
                check(!Client.dispatchLine("  hi  ", fm, consoleMetrics), "spaced line -> quit?");
                check(!Client.dispatchLine(" status ", fm, consoleMetrics), "status -> quit?");
                check(!Client.dispatchLine("METRICS", fm, consoleMetrics), "metrics -> quit?");
                quit = Client.dispatchLine("  quit  ", fm, consoleMetrics);
                check(Client.dispatchLine("exit", fm, consoleMetrics), "exit should quit");
            } finally {
                System.setOut(oldOut);
            }
            check(quit, "'  quit  ' did not quit");

            String out = buf.toString("UTF-8");
            // Empty payload echoes as "[SERVER PRIMARY] " + "".
            check(out.contains("[SERVER PRIMARY] \n"), "empty payload not echoed");
            // Whitespace-only payload "   " echoes with its spaces intact.
            check(out.contains("[SERVER PRIMARY]    \n"), "spaces payload not preserved");
            // Leading/trailing spaces preserved: "  hi  " -> "]   hi  ".
            check(out.contains("[SERVER PRIMARY]   hi  \n"), "spaced payload corrupted");
            check(out.contains("CONNECTED_PRIMARY"), "status command not handled");
            check(out.contains("COMMUNICATION & FAILOVER METRICS"), "metrics command not handled");

            // Three real payloads were sent (empty, spaces, spaced).
            check(fm.getMetrics().appOk() == 3,
                    "appOk=" + fm.getMetrics().appOk() + " (expected 3 payloads)");
            fm.shutdown();
        } finally {
            stopServer(p);
        }
    }
}
