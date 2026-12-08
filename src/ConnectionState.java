/**
 * Explicit client connection state machine.
 *
 *   DISCONNECTED --> CONNECTING --> CONNECTED_PRIMARY / CONNECTED_BACKUP
 *   CONNECTED_* --> FAILING_OVER --> CONNECTED_*  (successful failover)
 *   CONNECTED_* --> FAILING_OVER --> SERVICE_UNAVAILABLE (all endpoints down)
 *   SERVICE_UNAVAILABLE --> CONNECTING --> CONNECTED_*  (recovery)
 */
public enum ConnectionState {
    DISCONNECTED,
    CONNECTING,
    CONNECTED_PRIMARY,
    CONNECTED_BACKUP,
    FAILING_OVER,
    SERVICE_UNAVAILABLE
}
