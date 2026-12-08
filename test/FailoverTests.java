import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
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
}
