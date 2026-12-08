import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Client-side metrics. Instance-based so tests and multiple clients do not
 * share state. All elapsed times are measured with System.nanoTime().
 *
 * Timer semantics (all client-observed):
 *   connect      - TCP connect() call duration
 *   handshake    - heartbeat round-trip used to validate a fresh connection
 *   detection    - first failed heartbeat -> retry threshold reached
 *   failover     - start of endpoint switch -> connected (or all-down result)
 *   failback     - failback probe start -> validated primary installed
 *   interruption - first observed failure -> service restored (client view)
 *   unavailable  - time accumulated in SERVICE_UNAVAILABLE state
 *   recovery     - entry into SERVICE_UNAVAILABLE -> successful reconnect
 *
 * Availability is CLIENT-OBSERVED only (fraction of elapsed wall time the
 * client considered itself connected); it is not an independent
 * server-side measurement.
 */
public class Metrics {

    // ---- counters ----
    private final AtomicLong appRequestsOk = new AtomicLong();
    private final AtomicLong appRequestsFailed = new AtomicLong();
    private final AtomicLong heartbeatsOk = new AtomicLong();
    private final AtomicLong heartbeatsFailed = new AtomicLong();
    private final AtomicLong connectAttempts = new AtomicLong();
    private final AtomicLong connectSuccesses = new AtomicLong();

    // ---- timers: sum (nanos) + count + last ----
    private static class Timer {
        final LongAdder sumNanos = new LongAdder();
        final AtomicLong count = new AtomicLong();
        volatile long lastNanos = -1;

        void record(long nanos) {
            if (nanos < 0) {
                return;
            }
            sumNanos.add(nanos);
            count.incrementAndGet();
            lastNanos = nanos;
        }

        double avgMillis() {
            long c = count.get();
            return c == 0 ? -1 : (sumNanos.sum() / (double) c) / 1_000_000.0;
        }

        double lastMillis() {
            return lastNanos < 0 ? -1 : lastNanos / 1_000_000.0;
        }

        String avgStr() {
            return count.get() == 0 ? "n/a" : String.format("%.3f ms", avgMillis());
        }

        String lastStr() {
            return lastNanos < 0 ? "n/a" : String.format("%.3f ms", lastNanos / 1_000_000.0);
        }
    }

    private final Timer connectTimer = new Timer();
    private final Timer handshakeTimer = new Timer();
    private final Timer detectionTimer = new Timer();
    private final Timer failoverTimer = new Timer();
    private final Timer failbackTimer = new Timer();
    private final Timer interruptionTimer = new Timer();
    private final Timer unavailableTimer = new Timer();
    private final Timer recoveryTimer = new Timer();

    // Availability accounting.
    private final AtomicLong unavailableNanos = new AtomicLong();
    private volatile long unavailableSinceNanos = -1;
    private final long startNanos = System.nanoTime();

    // ---- counters API ----
    public void appRequestSucceeded() { appRequestsOk.incrementAndGet(); }
    public void appRequestFailed() { appRequestsFailed.incrementAndGet(); }
    public void heartbeatSucceeded() { heartbeatsOk.incrementAndGet(); }
    public void heartbeatFailed() { heartbeatsFailed.incrementAndGet(); }
    public void connectAttempted() { connectAttempts.incrementAndGet(); }
    public void connectSucceeded() { connectSuccesses.incrementAndGet(); }

    // ---- timers API ----
    public void recordConnect(long nanos) { connectTimer.record(nanos); }
    public void recordHandshake(long nanos) { handshakeTimer.record(nanos); }
    public void recordDetection(long nanos) { detectionTimer.record(nanos); }
    public void recordFailover(long nanos) { failoverTimer.record(nanos); }
    public void recordFailback(long nanos) { failbackTimer.record(nanos); }
    public void recordInterruption(long nanos) { interruptionTimer.record(nanos); }
    public void recordRecovery(long nanos) { recoveryTimer.record(nanos); }

    /** Call when the client enters a non-connected state. */
    public void noteServiceLost() {
        if (unavailableSinceNanos < 0) {
            unavailableSinceNanos = System.nanoTime();
        }
    }

    /** Call when the client returns to a connected state. */
    public void noteServiceRestored() {
        if (unavailableSinceNanos >= 0) {
            long elapsed = System.nanoTime() - unavailableSinceNanos;
            unavailableTimer.record(elapsed);
            unavailableNanos.addAndGet(elapsed);
            unavailableSinceNanos = -1;
        }
    }

    /** Close out any open unavailable window (e.g. at shutdown). */
    public void closeAvailabilityWindow() {
        noteServiceRestored();
    }

    // ---- reporting ----

    public long appOk() { return appRequestsOk.get(); }
    public long appFailed() { return appRequestsFailed.get(); }
    public long heartbeatsOkCount() { return heartbeatsOk.get(); }
    public long heartbeatsFailedCount() { return heartbeatsFailed.get(); }

    public long connectSamples() { return connectTimer.count.get(); }
    public long handshakeSamples() { return handshakeTimer.count.get(); }
    public long detectionSamples() { return detectionTimer.count.get(); }
    public long failoverSamples() { return failoverTimer.count.get(); }
    public long failbackSamples() { return failbackTimer.count.get(); }
    public double connectLastMillis() { return connectTimer.lastMillis(); }
    public double handshakeLastMillis() { return handshakeTimer.lastMillis(); }
    public double failbackLastMillis() { return failbackTimer.lastMillis(); }
    public long interruptionSamples() { return interruptionTimer.count.get(); }
    public long unavailableSamples() { return unavailableTimer.count.get(); }
    public long recoverySamples() { return recoveryTimer.count.get(); }

    public double appSuccessRate() {
        long total = appRequestsOk.get() + appRequestsFailed.get();
        return total == 0 ? 0.0 : appRequestsOk.get() * 100.0 / total;
    }

    /** Client-observed availability percentage over elapsed wall time. */
    public double availabilityPercent() {
        // Open unavailable window still counts as unavailable.
        long open = unavailableSinceNanos >= 0 ? System.nanoTime() - unavailableSinceNanos : 0;
        long total = System.nanoTime() - startNanos;
        if (total <= 0) {
            return 100.0;
        }
        long unavail = unavailableNanos.get() + open;
        return Math.max(0.0, (total - unavail) * 100.0 / total);
    }

    public void printReport() {
        System.out.println("\n===== COMMUNICATION & FAILOVER METRICS =====");
        System.out.println("App requests succeeded   : " + appRequestsOk.get());
        System.out.println("App requests failed      : " + appRequestsFailed.get());
        System.out.println("App success rate         : " + String.format("%.1f", appSuccessRate()) + "%");
        System.out.println("Heartbeats succeeded     : " + heartbeatsOk.get());
        System.out.println("Heartbeats failed        : " + heartbeatsFailed.get());
        System.out.println("Connect attempts/success : " + connectAttempts.get() + " / " + connectSuccesses.get());
        System.out.println("Connect time       (avg/last): " + connectTimer.avgStr() + " / " + connectTimer.lastStr());
        System.out.println("Handshake time     (avg/last): " + handshakeTimer.avgStr() + " / " + handshakeTimer.lastStr());
        System.out.println("Detection time     (avg/last): " + detectionTimer.avgStr() + " / " + detectionTimer.lastStr());
        System.out.println("Failover time      (avg/last): " + failoverTimer.avgStr() + " / " + failoverTimer.lastStr());
        System.out.println("Failback time      (avg/last): " + failbackTimer.avgStr() + " / " + failbackTimer.lastStr());
        System.out.println("Interruption time  (avg/last): " + interruptionTimer.avgStr() + " / " + interruptionTimer.lastStr());
        System.out.println("Unavailable time   (avg/last): " + unavailableTimer.avgStr() + " / " + unavailableTimer.lastStr());
        System.out.println("Recovery time      (avg/last): " + recoveryTimer.avgStr() + " / " + recoveryTimer.lastStr());
        System.out.println("Client-observed availability : " + String.format("%.1f", availabilityPercent()) + "%");
        System.out.println("==========================================\n");
    }
}
