/**
 * Primary TCP server on port 5000.
 * Run in its own terminal:  java PrimaryServer
 * Type "stop" and press Enter (or Ctrl+C) to shut it down.
 */
public class PrimaryServer {
    public static void main(String[] args) {
        new ServiceServer(5000, "PRIMARY").start();
    }
}
