/**
 * Backup TCP server on port 6000.
 * Run in its own terminal:  java BackupServer
 * Type "stop" and press Enter (or Ctrl+C) to shut it down.
 */
public class BackupServer {
    public static void main(String[] args) {
        new ServiceServer(6000, "BACKUP").start();
    }
}
