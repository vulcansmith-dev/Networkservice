/**
 * Backup TCP server. Default endpoint comes from server.1.* in
 * failover.properties (default 127.0.0.1:6000); an optional port argument
 * overrides it.
 *
 * Run in its own terminal:  java BackupServer [port]
 * Type "stop" and press Enter (or Ctrl+C) to shut it down.
 */
public class BackupServer {
    public static void main(String[] args) {
        FailoverConfig config = FailoverConfig.load();
        int port = args.length > 0 ? Integer.parseInt(args[0])
                : (config.endpoints.size() > 1 ? config.endpoints.get(1).port : 6000);
        String name = config.endpoints.size() > 1 ? config.endpoints.get(1).name : "BACKUP-1";
        try {
            new ServiceServer(port, name, config).start();
        } catch (IllegalStateException e) {
            System.err.println("[" + name + "] " + e.getMessage());
            System.exit(1);
        }
    }
}
