#!/bin/bash
#
# TAO Collector Watchdog
#
# Monitors the collector process and automatically restarts it if:
# 1. Process is not running
# 2. Heartbeat is stale (>120 seconds)
# 3. Circuit breaker was triggered
#
# Usage:
#   ./watchdog.sh start    - Start collector with watchdog monitoring
#   ./watchdog.sh stop     - Stop collector and watchdog
#   ./watchdog.sh status   - Show current status
#   ./watchdog.sh restart  - Restart collector
#
# Run in cron: */2 * * * * /path/to/watchdog.sh check
#

set -euo pipefail

PROJECT_DIR="/Users/alessio/Desktop/Projects/tao data collection"
HEARTBEAT_FILE="/tmp/tao_collector_heartbeat"
PID_FILE="/tmp/tao_collector.pid"
LOG_DIR="${PROJECT_DIR}"
WATCHDOG_LOG="${LOG_DIR}/watchdog.log"

# Heartbeat timeout in seconds
HEARTBEAT_TIMEOUT=120

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log() {
    local level="$1"
    shift
    local msg="$*"
    local timestamp=$(date '+%Y-%m-%d %H:%M:%S')
    echo -e "[$timestamp] [$level] $msg" >> "$WATCHDOG_LOG"
    echo -e "[$timestamp] [$level] $msg"
}

get_collector_pid() {
    if [[ -f "$PID_FILE" ]]; then
        local pid=$(cat "$PID_FILE")
        if ps -p "$pid" > /dev/null 2>&1; then
            echo "$pid"
            return 0
        fi
    fi
    # Fallback: find by process name
    pgrep -f "python.*run_collector.py" 2>/dev/null | head -1 || true
}

is_running() {
    local pid=$(get_collector_pid)
    [[ -n "$pid" ]] && ps -p "$pid" > /dev/null 2>&1
}

check_heartbeat() {
    if [[ ! -f "$HEARTBEAT_FILE" ]]; then
        echo "no_file"
        return 0
    fi
    
    # Get file modification time
    local file_time=$(stat -f %m "$HEARTBEAT_FILE" 2>/dev/null || stat -c %Y "$HEARTBEAT_FILE" 2>/dev/null)
    local now=$(date +%s)
    local age=$((now - file_time))
    
    if [[ $age -gt $HEARTBEAT_TIMEOUT ]]; then
        echo "stale:$age"
        return 0
    fi
    
    # Check for circuit breaker
    if grep -q "phase=circuit_breaker\|phase=executor_exhausted" "$HEARTBEAT_FILE" 2>/dev/null; then
        echo "circuit_breaker"
        return 0
    fi
    
    echo "healthy:$age"
    return 0
}

start_collector() {
    if is_running; then
        log "INFO" "Collector already running (PID: $(get_collector_pid))"
        return 0
    fi
    
    log "INFO" "Starting collector..."
    
    cd "$PROJECT_DIR"
    source venv/bin/activate
    
    # Clean up old heartbeat
    rm -f "$HEARTBEAT_FILE"
    
    # Start collector with caffeinate
    caffeinate -i python run_collector.py >> "${LOG_DIR}/collector.log" 2>&1 &
    local pid=$!
    echo "$pid" > "$PID_FILE"
    
    log "INFO" "Collector started (PID: $pid)"
    
    # Wait for initial heartbeat
    sleep 5
    if is_running; then
        log "INFO" "${GREEN}Collector running successfully${NC}"
        return 0
    else
        log "ERROR" "${RED}Collector failed to start${NC}"
        return 1
    fi
}

stop_collector() {
    local pid=$(get_collector_pid)
    if [[ -z "$pid" ]]; then
        log "INFO" "Collector not running"
        return 0
    fi
    
    log "INFO" "Stopping collector (PID: $pid)..."
    
    # Graceful shutdown
    kill -TERM "$pid" 2>/dev/null || true
    
    # Wait up to 10 seconds
    local count=0
    while ps -p "$pid" > /dev/null 2>&1 && [[ $count -lt 10 ]]; do
        sleep 1
        ((count++))
    done
    
    # Force kill if still running
    if ps -p "$pid" > /dev/null 2>&1; then
        log "WARN" "Force killing collector..."
        kill -9 "$pid" 2>/dev/null || true
    fi
    
    rm -f "$PID_FILE"
    log "INFO" "Collector stopped"
}

restart_collector() {
    log "INFO" "Restarting collector..."
    stop_collector
    sleep 2
    start_collector
}

show_status() {
    echo ""
    echo "=== TAO Collector Status ==="
    echo ""
    
    if is_running; then
        local pid=$(get_collector_pid)
        echo -e "Process: ${GREEN}RUNNING${NC} (PID: $pid)"
    else
        echo -e "Process: ${RED}NOT RUNNING${NC}"
    fi
    
    local heartbeat=$(check_heartbeat)
    case "$heartbeat" in
        no_file)
            echo -e "Heartbeat: ${YELLOW}NO FILE${NC}"
            ;;
        stale:*)
            local age="${heartbeat#stale:}"
            echo -e "Heartbeat: ${RED}STALE${NC} (${age}s old)"
            ;;
        circuit_breaker)
            echo -e "Heartbeat: ${RED}CIRCUIT BREAKER TRIGGERED${NC}"
            ;;
        healthy:*)
            local age="${heartbeat#healthy:}"
            echo -e "Heartbeat: ${GREEN}HEALTHY${NC} (${age}s ago)"
            ;;
    esac
    
    # Show heartbeat contents
    if [[ -f "$HEARTBEAT_FILE" ]]; then
        echo ""
        echo "Heartbeat details:"
        cat "$HEARTBEAT_FILE"
    fi
    
    echo ""
}

check_and_restart() {
    # Called by cron to check health and restart if needed
    
    if ! is_running; then
        log "WARN" "Collector not running - starting..."
        start_collector
        return
    fi
    
    local heartbeat=$(check_heartbeat)
    case "$heartbeat" in
        no_file)
            log "WARN" "No heartbeat file - restarting..."
            restart_collector
            ;;
        stale:*)
            local age="${heartbeat#stale:}"
            log "WARN" "Stale heartbeat (${age}s) - restarting..."
            restart_collector
            ;;
        circuit_breaker)
            log "ERROR" "Circuit breaker triggered - restarting..."
            restart_collector
            ;;
        healthy:*)
            # Everything OK, no action needed
            ;;
    esac
}

# Main command dispatch
case "${1:-status}" in
    start)
        start_collector
        ;;
    stop)
        stop_collector
        ;;
    restart)
        restart_collector
        ;;
    status)
        show_status
        ;;
    check)
        # Silent check for cron
        check_and_restart
        ;;
    *)
        echo "Usage: $0 {start|stop|restart|status|check}"
        exit 1
        ;;
esac
