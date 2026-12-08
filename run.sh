#!/usr/bin/env bash
# Network Service Failover - build, test & run helper (Linux/macOS)
#
# Usage:
#   ./run.sh compile     compile sources into classes/
#   ./run.sh test        compile sources + tests, run automated suite
#   ./run.sh primary     start primary server   (terminal 1)
#   ./run.sh backup      start backup server    (terminal 2)
#   ./run.sh client      start client           (terminal 3)
#   ./run.sh all         compile, then print the three run commands
#
# Optional: copy failover.properties.example to failover.properties to
# configure endpoints, timeouts, retries and failback.
#
# To simulate primary failure: type "stop" + Enter in the primary terminal,
# or run:  pkill -f PrimaryServer

set -e
cd "$(dirname "$0")"

JAVAC="javac"
if ! command -v javac >/dev/null 2>&1; then
    # JRE-only installs still ship the jdk.compiler module.
    JAVAC="java -m jdk.compiler/com.sun.tools.javac.Main"
fi

compile_src() {
    mkdir -p classes
    $JAVAC -d classes src/*.java
}

compile_all() {
    compile_src
    $JAVAC -cp classes -d classes test/*.java
}

case "${1:-all}" in
    compile) compile_src; echo "Compiled -> classes/" ;;
    test)
        compile_all
        java -Dfailover.quiet=true -cp classes TestRunner
        ;;
    primary) compile_src; java -cp classes PrimaryServer ;;
    backup)  compile_src; java -cp classes BackupServer ;;
    client)  compile_src; java -cp classes Client ;;
    all)
        compile_src
        cat <<'EOF'
Open three terminals and run:

  Terminal 1:  ./run.sh primary
  Terminal 2:  ./run.sh backup
  Terminal 3:  ./run.sh client

Then, to test failover, type "stop" in Terminal 1 (or: pkill -f PrimaryServer).
Run ./run.sh test to execute the automated test suite.
EOF
        ;;
    *)
        echo "Unknown command: $1" >&2
        echo "Usage: ./run.sh [compile|test|primary|backup|client|all]" >&2
        exit 1
        ;;
esac
