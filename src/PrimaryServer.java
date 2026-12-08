/**
 * Primary TCP server. Default endpoint comes from server.0.* in
 * failover.properties (default 127.0.0.1:5000); an optional port argument
 * overrides it.
 *
 * Run in its own terminal:  java PrimaryServer [port]
 * Type "stop" and press Enter (or Ctrl+C) to shut it down.
 */
public class PrimaryServer {
    public static void main(String[] args) {
        FailoverConfig config = FailoverConfig.load();
        int port = args.length > 0 ? Integer.parseInt(args[0]) : config.primary().port;
        String name = config.primary().name;
        try {
            new ServiceServer(port, name, config).start();
        } catch (IllegalStateException e) {
            System.err.println("[" + name + "] " + e.getMessage());
            System.exit(1);
        }
    }
}
