import java.util.concurrent.atomic.AtomicLong;

/**
 * Collects and reports client-side communication and failover statistics.
 * All counters are thread-safe because the heartbeat thread and the user
 * input thread update them concurrently.
 */
public class Metrics {

    private static final AtomicLong successfulMessages = new AtomicLong();
    private static final AtomicLong failedMessages = new AtomicLong();

    // Timing values (nanoseconds), set by FailoverManager during failover.
    private static volatile long failureDetectionNanos = -1;
    private static volatile long backupConnectNanos = -1;
    private static volatile long totalFailoverNanos = -1;
    private static volatile long downtimeNanos = -1;

    public static void messageSucceeded() {
        successfulMessages.incrementAndGet();
    }

    public static void messageFailed() {
        failedMessages.incrementAndGet();
    }

    public static void recordFailureDetection(long nanos) {
        failureDetectionNanos = nanos;
    }

    public static void recordBackupConnect(long nanos) {
        backupConnectNanos = nanos;
    }

    public static void recordTotalFailover(long nanos) {
        totalFailoverNanos = nanos;
    }

    public static void recordDowntime(long nanos) {
        downtimeNanos = nanos;
    }

    private static String millis(long nanos) {
        return nanos < 0 ? "n/a" : String.format("%.3f ms", nanos / 1_000_000.0);
    }

    public static void printReport() {
        long ok = successfulMessages.get();
        long fail = failedMessages.get();
        double total = ok + fail;
        double rate = total == 0 ? 0.0 : (ok * 100.0 / total);

        System.out.println("\n===== COMMUNICATION METRICS =====");
        System.out.println("Successful messages      : " + ok);
        System.out.println("Failed messages          : " + fail);
        System.out.println("Communication success    : " + String.format("%.1f", rate) + "%");
        System.out.println("Failure detection time   : " + millis(failureDetectionNanos));
        System.out.println("Backup connect time      : " + millis(backupConnectNanos));
        System.out.println("Total failover time      : " + millis(totalFailoverNanos));
        System.out.println("Estimated downtime       : " + millis(downtimeNanos));
        System.out.println("================================\n");
    }
}
