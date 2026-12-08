/**
 * Shared wire protocol for the failover service. Line-based UTF-8 text:
 *
 *   client -> "HEARTBEAT <seq>"          server -> "HEARTBEAT_OK <serverName> <seq>"
 *   client -> "MSG <id> <payload>"       server -> "ACK <id> <serverName> <payload>"
 *   anything else                        server -> "ERR unknown command"
 *
 * Sequence numbers / message IDs let the client detect stale, duplicated or
 * invalid responses on a reused connection.
 */
public final class Protocol {

    private Protocol() {
    }

    public static String heartbeat(long seq) {
        return "HEARTBEAT " + seq;
    }

    /**
     * Builds an application message. The protocol is line-based, so payloads
     * containing CR or LF are rejected with IllegalArgumentException; all
     * other characters (including non-ASCII, transported as UTF-8) are allowed.
     */
    public static String message(long id, String payload) {
        if (payload.indexOf('\n') >= 0 || payload.indexOf('\r') >= 0) {
            throw new IllegalArgumentException(
                    "payload must not contain CR or LF (line-based protocol)");
        }
        return "MSG " + id + " " + payload;
    }

    /**
     * Server-side dispatch. Returns the response line for a request line.
     */
    public static String respond(String line, String serverName) {
        if (line == null) {
            return null;
        }
        String trimmed = line.trim();
        if (trimmed.equals("HEARTBEAT") || trimmed.startsWith("HEARTBEAT ")) {
            String seq = trimmed.length() > "HEARTBEAT".length()
                    ? trimmed.substring("HEARTBEAT".length()).trim()
                    : "-";
            return "HEARTBEAT_OK " + serverName + " " + seq;
        }
        if (line.startsWith("MSG ")) {
            // Format: MSG <id> <payload...>. The payload is EVERYTHING after
            // the second space, preserved byte-for-byte (leading/trailing
            // spaces kept, empty payload allowed as "MSG <id> ").
            int sp = line.indexOf(' ', 4);
            if (sp < 0) {
                return "ERR malformed MSG";
            }
            String id = line.substring(4, sp);
            String payload = line.substring(sp + 1);
            return "ACK " + id + " " + serverName + " " + payload;
        }
        return "ERR unknown command";
    }

    /** True if the line is a valid heartbeat reply carrying the expected seq. */
    public static boolean isHeartbeatOk(String line, long expectedSeq) {
        if (line == null) {
            return false;
        }
        String[] parts = line.trim().split("\\s+");
        // HEARTBEAT_OK <serverName> <seq>
        return parts.length >= 3
                && parts[0].equals("HEARTBEAT_OK")
                && parts[parts.length - 1].equals(Long.toString(expectedSeq));
    }

    /**
     * Parses "ACK <id> <serverName> <payload...>".
     * The payload is everything after the second space and is preserved
     * exactly (leading/trailing spaces kept; may be empty). Returns the
     * result, or null if the line is not an ACK for expectedId.
     */
    public static AckResult parseAck(String line, long expectedId) {
        if (line == null || !line.startsWith("ACK ")) {
            return null;
        }
        int sp1 = line.indexOf(' ', 4);
        if (sp1 < 0) {
            return null;
        }
        String idStr = line.substring(4, sp1);
        long id;
        try {
            id = Long.parseLong(idStr);
        } catch (NumberFormatException e) {
            return null;
        }
        if (id != expectedId) {
            return null;
        }
        int sp2 = line.indexOf(' ', sp1 + 1);
        if (sp2 < 0) {
            // "ACK <id> <serverName>" with no payload field at all.
            return new AckResult(line.substring(sp1 + 1), "");
        }
        String serverName = line.substring(sp1 + 1, sp2);
        String payload = line.substring(sp2 + 1);
        return new AckResult(serverName, payload);
    }

    public static class AckResult {
        public final String serverName;
        public final String payload;

        AckResult(String serverName, String payload) {
            this.serverName = serverName;
            this.payload = payload;
        }
    }
}
