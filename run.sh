#!/usr/bin/env bash
# Network Service Failover - build & run helper (Linux/macOS)
#
# Usage:
#   ./run.sh compile          compile all sources into classes/
#   ./run.sh primary          start primary server   (terminal 1)
#   ./run.sh backup           start backup server    (terminal 2)
#   ./run.sh client           start client           (terminal 3)
#   ./run.sh all              compile, then print the three run commands
#
# To simulate primary failure:  type "stop" + Enter in the primary terminal,
# or run:  pkill -f PrimaryServer

set -e
cd "$(dirname "$0")"

compile() {
    mkdir -p classes
    if command -v javac >/dev/null 2>&1; then
        javac -d classes src/*.java
    else
        # JRE-only installs still ship the jdk.compiler module.
        java -m jdk.compiler/com.sun.tools.javac.Main -d classes src/*.java
    fi
    echo "Compiled -> classes/"
}

case "${1:-all}" in
    compile) compile ;;
    primary) compile; java -cp classes PrimaryServer ;;
    backup)  compile; java -cp classes BackupServer ;;
    client)  compile; java -cp classes Client ;;
    all)
        compile
        cat <<'EOF'
Open three terminals and run:

  Terminal 1:  ./run.sh primary
  Terminal 2:  ./run.sh backup
  Terminal 3:  ./run.sh client

Then, to test failover, type "stop" in Terminal 1 (or: pkill -f PrimaryServer).
EOF
        ;;
    *)
        echo "Unknown command: $1" >&2
        echo "Usage: ./run.sh [compile|primary|backup|client|all]" >&2
        exit 1
        ;;
esac
