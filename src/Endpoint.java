/**
 * A TCP service endpoint (host + port + display name).
 */
public class Endpoint {
    public final String host;
    public final int port;
    public final String name;

    public Endpoint(String host, int port, String name) {
        this.host = host;
        this.port = port;
        this.name = name;
    }

    public String label() {
        return name + " (" + host + ":" + port + ")";
    }

    @Override
    public String toString() {
        return label();
    }
}
