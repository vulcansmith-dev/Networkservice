import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Shared TCP echo/heartbeat service used by both the primary and backup
 * servers. Speaks a simple line-based text protocol:
 *
 *   client -> "HEARTBEAT"      server -> "HEARTBEAT_OK <serverName>"
 *   client -> any other line   server -> "ECHO: <line>"
 *
 * Typing "stop" (or "quit") in the server's terminal shuts it down.
 */
public class ServiceServer {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private final int port;
    private final String name;
    private ServerSocket serverSocket;
    private volatile boolean running = true;

    public ServiceServer(int port, String name) {
        this.port = port;
        this.name = name;
    }

    private void log(String message) {
        System.out.println("[" + name + " " + LocalTime.now().format(TS) + "] " + message);
    }

    public void start() {
        // Watch stdin so the server can be stopped cleanly from its terminal.
        Thread console = new Thread(() -> {
            try {
                BufferedReader consoleIn = new BufferedReader(new InputStreamReader(System.in));
                while (running) {
                    String line = consoleIn.readLine();
                    if (line == null) {
                        return; // stdin closed (e.g. background process); keep serving
                    }
                    if (line.equalsIgnoreCase("stop") || line.equalsIgnoreCase("quit")) {
                        log("Shutdown command received.");
                        shutdown();
                        return;
                    }
                }
            } catch (IOException ignored) {
            }
        });
        console.setDaemon(true);
        console.start();

        try {
            serverSocket = new ServerSocket(port);
        } catch (IOException e) {
            System.err.println("[" + name + "] Cannot bind port " + port + ": " + e.getMessage());
            System.exit(1);
        }
        log("Listening on port " + port);

        while (running) {
            try {
                Socket client = serverSocket.accept();
                log("Client connected: " + client.getInetAddress().getHostAddress()
                        + ":" + client.getPort());
                Thread handler = new Thread(() -> handleClient(client));
                handler.setDaemon(true);
                handler.start();
            } catch (IOException e) {
                if (running) {
                    log("Accept error: " + e.getMessage());
                }
            }
        }
    }

    private void handleClient(Socket client) {
        String peer = client.getInetAddress().getHostAddress() + ":" + client.getPort();
        try (Socket ignored = client;
             BufferedReader in = new BufferedReader(new InputStreamReader(client.getInputStream()));
             PrintWriter out = new PrintWriter(client.getOutputStream(), true)) {

            String line;
            while ((line = in.readLine()) != null) {
                if (line.equals("HEARTBEAT")) {
                    out.println("HEARTBEAT_OK " + name);
                } else {
                    out.println("ECHO: " + line);
                }
                out.flush();
                log("From " + peer + ": " + line);
            }
        } catch (IOException e) {
            log("Client " + peer + " disconnected: " + e.getMessage());
        }
        log("Client " + peer + " session ended.");
    }

    public synchronized void shutdown() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {
        }
        log("Server stopped.");
    }
}
