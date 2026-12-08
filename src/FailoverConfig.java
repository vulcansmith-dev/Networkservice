import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Runtime configuration for the failover client and servers.
 *
 * Defaults are used when no properties file is present. A properties file
 * (default name: failover.properties in the working directory, or a path
 * passed on the command line) may override any value. System properties
 * (-Dkey=value) take highest precedence.
 *
 * Endpoint configuration is index-based; index 0 is the primary server and
 * indexes 1..n are backups, tried in order:
 *
 *   server.0.name=PRIMARY
 *   server.0.host=127.0.0.1
 *   server.0.port=5000
 *   server.1.name=BACKUP-1
 *   server.1.host=127.0.0.1
 *   server.1.port=6000
 *   server.2.name=BACKUP-2
 *   server.2.host=127.0.0.1
 *   server.2.port=6001
 *
 * Other keys:
 *   connect.timeout.ms=2000
 *   response.timeout.ms=2000
 *   heartbeat.interval.ms=1000
 *   max.retries=3
 *   failback.enabled=false
 *   failback.interval.ms=10000
 *   server.max.connections=50
 *   server.idle.timeout.ms=60000
 *   server.worker.threads=16
 */
public class FailoverConfig {

    public final List<Endpoint> endpoints;
    public final int connectTimeoutMs;
    public final int responseTimeoutMs;
    public final int heartbeatIntervalMs;
    public final int maxRetries;
    public final boolean failbackEnabled;
    public final int failbackIntervalMs;
    public final int serverMaxConnections;
    public final int serverIdleTimeoutMs;
    public final int serverWorkerThreads;

    private FailoverConfig(Builder b) {
        this.endpoints = List.copyOf(b.endpoints);
        this.connectTimeoutMs = b.connectTimeoutMs;
        this.responseTimeoutMs = b.responseTimeoutMs;
        this.heartbeatIntervalMs = b.heartbeatIntervalMs;
        this.maxRetries = b.maxRetries;
        this.failbackEnabled = b.failbackEnabled;
        this.failbackIntervalMs = b.failbackIntervalMs;
        this.serverMaxConnections = b.serverMaxConnections;
        this.serverIdleTimeoutMs = b.serverIdleTimeoutMs;
        this.serverWorkerThreads = b.serverWorkerThreads;
    }

    public Endpoint primary() {
        return endpoints.get(0);
    }

    public List<Endpoint> backups() {
        return endpoints.subList(1, endpoints.size());
    }

    /** Loads configuration: defaults < properties file < system properties. */
    public static FailoverConfig load() {
        return load(null);
    }

    /** Loads configuration, optionally from an explicit properties file path. */
    public static FailoverConfig load(String propertiesPath) {
        Properties props = new Properties();
        Path path = propertiesPath != null
                ? Path.of(propertiesPath)
                : Path.of("failover.properties");
        try (InputStream in = Files.newInputStream(path)) {
            props.load(in);
            System.out.println("[CONFIG] Loaded " + path.toAbsolutePath());
        } catch (IOException e) {
            // No config file: defaults apply.
        }
        return fromProperties(props);
    }

    public static FailoverConfig fromProperties(Properties fileProps) {
        // Lookup order: system property > file property > default.
        java.util.function.Function<String, String> get = key -> {
            String v = System.getProperty(key);
            if (v == null) {
                v = fileProps.getProperty(key);
            }
            return v;
        };

        Builder b = new Builder();

        // Endpoints: server.0 .. server.N (contiguous from 0).
        for (int i = 0; ; i++) {
            String host = get.apply("server." + i + ".host");
            String portStr = get.apply("server." + i + ".port");
            if (host == null && portStr == null) {
                break;
            }
            String name = get.apply("server." + i + ".name");
            if (name == null) {
                name = i == 0 ? "PRIMARY" : "BACKUP-" + i;
            }
            if (host != null && host.trim().isEmpty()) {
                throw new IllegalArgumentException("server." + i + ".host must not be empty");
            }
            String h = host != null ? host.trim() : "127.0.0.1";
            int p;
            if (portStr != null) {
                p = parseInt("server." + i + ".port", portStr);
            } else {
                p = i == 0 ? 5000 : 6000 + i - 1;
            }
            if (p < 1 || p > 65535) {
                throw new IllegalArgumentException(
                        "server." + i + ".port must be in range 1-65535, got " + p);
            }
            if (name.trim().isEmpty()) {
                throw new IllegalArgumentException("server." + i + ".name must not be empty");
            }
            b.endpoints.add(new Endpoint(h, p, name.trim()));
        }
        // Detect orphaned higher-numbered endpoints (e.g. server.2 defined
        // while server.1 is missing) instead of silently ignoring them.
        int maxDefined = highestEndpointIndex(fileProps);
        if (maxDefined >= b.endpoints.size()) {
            throw new IllegalArgumentException(
                    "endpoint index gap: server." + b.endpoints.size()
                    + ".* is missing but server." + maxDefined + ".* is defined");
        }
        if (b.endpoints.isEmpty()) {
            b.endpoints.add(new Endpoint("127.0.0.1", 5000, "PRIMARY"));
            b.endpoints.add(new Endpoint("127.0.0.1", 6000, "BACKUP-1"));
        }

        b.connectTimeoutMs = getPositiveInt(get, "connect.timeout.ms", 2000);
        b.responseTimeoutMs = getPositiveInt(get, "response.timeout.ms", 2000);
        b.heartbeatIntervalMs = getPositiveInt(get, "heartbeat.interval.ms", 1000);
        b.maxRetries = getPositiveInt(get, "max.retries", 3);
        b.failbackEnabled = getBool(get, "failback.enabled", false);
        b.failbackIntervalMs = getPositiveInt(get, "failback.interval.ms", 10000);
        b.serverMaxConnections = getPositiveInt(get, "server.max.connections", 50);
        b.serverIdleTimeoutMs = getPositiveInt(get, "server.idle.timeout.ms", 60000);
        b.serverWorkerThreads = getPositiveInt(get, "server.worker.threads", 16);
        return b.build();
    }

    private static int parseInt(String key, String raw) {
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be an integer, got '" + raw + "'");
        }
    }

    private static int getPositiveInt(java.util.function.Function<String, String> get,
                                      String key, int def) {
        String v = get.apply(key);
        if (v == null) {
            return def;
        }
        int n = parseInt(key, v);
        if (n <= 0) {
            throw new IllegalArgumentException(key + " must be > 0, got " + n);
        }
        return n;
    }

    private static boolean getBool(java.util.function.Function<String, String> get, String key, boolean def) {
        String v = get.apply(key);
        if (v == null) {
            return def;
        }
        String t = v.trim();
        if (t.equalsIgnoreCase("true")) {
            return true;
        }
        if (t.equalsIgnoreCase("false")) {
            return false;
        }
        throw new IllegalArgumentException(
                key + " must be 'true' or 'false' (case-insensitive), got '" + v + "'");
    }

    /** Highest server.N index mentioned in file or system properties (-1 if none). */
    private static int highestEndpointIndex(Properties fileProps) {
        int max = -1;
        for (Properties p : new Properties[]{fileProps, System.getProperties()}) {
            for (String key : p.stringPropertyNames()) {
                if (key.startsWith("server.") && key.contains(".")) {
                    String[] parts = key.split("\\.");
                    if (parts.length >= 2) {
                        try {
                            max = Math.max(max, Integer.parseInt(parts[1]));
                        } catch (NumberFormatException ignored) {
                        }
                    }
                }
            }
        }
        return max;
    }

    /** Minimal config for tests: explicit endpoints + small timeouts. */
    public static FailoverConfig forTest(List<Endpoint> endpoints) {
        Builder b = new Builder();
        b.endpoints.addAll(endpoints);
        b.connectTimeoutMs = 500;
        b.responseTimeoutMs = 500;
        b.heartbeatIntervalMs = 200;
        b.maxRetries = 3;
        b.failbackEnabled = false;
        b.failbackIntervalMs = 1000;
        b.serverMaxConnections = 50;
        b.serverIdleTimeoutMs = 30000;
        b.serverWorkerThreads = 8;
        return b.build();
    }

    private static class Builder {
        List<Endpoint> endpoints = new ArrayList<>();
        int connectTimeoutMs, responseTimeoutMs, heartbeatIntervalMs, maxRetries;
        boolean failbackEnabled;
        int failbackIntervalMs, serverMaxConnections, serverIdleTimeoutMs, serverWorkerThreads;
        FailoverConfig build() { return new FailoverConfig(this); }
    }
}
