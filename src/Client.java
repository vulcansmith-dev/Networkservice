import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;

/**
 * Interactive failover client.
 *
 * Usage: java Client [propertiesFile]
 *
 * Connects to the primary endpoint, exchanges MSG/ACK application messages
 * typed in the terminal, and runs a background heartbeat scheduler that
 * detects server failure and fails over automatically (optionally failing
 * back if failback.enabled=true). No restart is required after failover.
 *
 * Commands: "metrics"/"stats" prints statistics, "status" prints state,
 *           "quit"/"exit" ends the client.
 */
public class Client {

    public static void main(String[] args) {
        FailoverConfig config = args.length > 0
                ? FailoverConfig.load(args[0])
                : FailoverConfig.load();
        Metrics metrics = new Metrics();
        FailoverManager fm = new FailoverManager(config, metrics);

        System.out.println("=== Network Service Failover Client ===");
        System.out.println("Endpoints (in failover order):");
        for (int i = 0; i < config.endpoints.size(); i++) {
            System.out.println("  [" + i + "] " + config.endpoints.get(i).label());
        }
        System.out.println("Heartbeat every " + config.heartbeatIntervalMs + " ms,"
                + " response timeout " + config.responseTimeoutMs + " ms,"
                + " retries " + config.maxRetries
                + (config.failbackEnabled ? ", failback ON" : ""));

        if (!fm.start()) {
            System.out.println("[CLIENT] No server reachable at startup;"
                    + " will keep retrying in background.");
        } else {
            System.out.println("[CLIENT] Connected to " + fm.getCurrentEndpoint().label());
        }
        fm.startHeartbeatScheduler();

        BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
        try {
            String line;
            while ((line = console.readLine()) != null) {
                if (dispatchLine(line, fm, metrics)) {
                    break;
                }
            }
        } catch (IOException e) {
            System.out.println("[CLIENT] Console input error: " + e.getMessage());
        } finally {
            fm.shutdown();
            metrics.printReport();
            System.out.println("[CLIENT] Goodbye.");
        }
    }

    /**
     * Handles one console input line. Commands are recognized on the
     * TRIMMED text; everything else — including empty and whitespace-only
     * lines — is sent verbatim as an application payload (the protocol
     * supports empty payloads and preserves spaces).
     *
     * @return true if the client should quit.
     */
    static boolean dispatchLine(String line, FailoverManager fm, Metrics metrics) {
        String trimmed = line.trim();
        if (trimmed.equalsIgnoreCase("quit") || trimmed.equalsIgnoreCase("exit")) {
            return true;
        }
        if (trimmed.equalsIgnoreCase("metrics") || trimmed.equalsIgnoreCase("stats")) {
            metrics.printReport();
            return false;
        }
        if (trimmed.equalsIgnoreCase("status")) {
            System.out.println("[CLIENT] State=" + fm.getState()
                    + " current=" + (fm.getCurrentEndpoint() == null
                            ? "NONE" : fm.getCurrentEndpoint().label()));
            return false;
        }
        if (!fm.isConnected()) {
            System.out.println("[CLIENT] SERVICE UNAVAILABLE (state=" + fm.getState()
                    + ") - message not sent. Waiting for a server ...");
            return false;
        }
        Protocol.AckResult ack;
        try {
            // Send the raw line so leading/trailing spaces in the payload
            // survive end-to-end (Protocol preserves them).
            ack = fm.sendMessage(line);
        } catch (IllegalArgumentException e) {
            System.out.println("[CLIENT] " + e.getMessage());
            return false;
        }
        if (ack != null) {
            System.out.println("[SERVER " + ack.serverName + "] " + ack.payload);
        } else if (fm.isConnected()) {
            System.out.println("[CLIENT] No valid response (message counted as failed;"
                    + " not retried to avoid duplicates).");
        }
        return false;
    }
}
