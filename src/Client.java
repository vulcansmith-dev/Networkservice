import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Interactive failover client.
 *
 * Connects to the primary server (port 5000), exchanges messages typed in
 * the terminal, and runs a background heartbeat scheduler that detects
 * primary failure and switches automatically to the backup server
 * (port 6000). No restart is required after failover.
 *
 * Commands:  "metrics"/"stats" prints statistics,  "quit"/"exit" ends client.
 */
public class Client {

    private static final int HEARTBEAT_INTERVAL_MS = 1000;

    public static void main(String[] args) {
        FailoverManager fm = new FailoverManager();

        System.out.println("=== Network Service Failover Client ===");
        System.out.println("Connecting to PRIMARY server (127.0.0.1:5000) ...");

        if (!fm.connectInitial()) {
            System.out.println("[CLIENT] Primary unavailable at startup; will keep retrying in background.");
        } else {
            System.out.println("[CLIENT] Connected to " + fm.currentServerName()
                    + ". Type messages below (\"metrics\" for stats, \"quit\" to exit).");
        }

        // Background heartbeat / failover scheduler.
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat-scheduler");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(() -> {
            try {
                fm.heartbeatTick();
            } catch (Exception e) {
                System.out.println("[CLIENT] Heartbeat error: " + e.getMessage());
            }
        }, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS);

        // Foreground: read user messages from the terminal.
        BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
        try {
            String line;
            while ((line = console.readLine()) != null) {
                String trimmed = line.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (trimmed.equalsIgnoreCase("quit") || trimmed.equalsIgnoreCase("exit")) {
                    break;
                }
                if (trimmed.equalsIgnoreCase("metrics") || trimmed.equalsIgnoreCase("stats")) {
                    Metrics.printReport();
                    continue;
                }
                if (!fm.isServiceAvailable()) {
                    System.out.println("[CLIENT] SERVICE UNAVAILABLE - message not sent. "
                            + "Waiting for a server to come back ...");
                    Metrics.messageFailed();
                    continue;
                }
                String response = fm.sendMessage(trimmed);
                if (response != null) {
                    System.out.println("[SERVER " + fm.currentServerName() + "] " + response);
                } else if (fm.isServiceAvailable()) {
                    System.out.println("[CLIENT] No response from server (message may be retried after failover).");
                }
            }
        } catch (IOException e) {
            System.out.println("[CLIENT] Console input error: " + e.getMessage());
        } finally {
            scheduler.shutdownNow();
            System.out.println("[CLIENT] Goodbye.");
        }
    }
}
