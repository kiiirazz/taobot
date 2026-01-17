#!/bin/bash
#
# dTAO Data Collector Monitor
# Usage: ./monitor.sh         (snapshot)
#        ./monitor.sh -f      (follow live logs)
#
cd "/Users/alessio/Desktop/Projects/tao data collection"
source venv/bin/activate 2>/dev/null

echo ""
echo "╔════════════════════════════════════════════════════╗"
echo "║       dTAO Data Collector - Live Monitor           ║"
echo "╚════════════════════════════════════════════════════╝"
echo ""

# Check process
PID=$(pgrep -f "python run_collector.py")
if [ -n "$PID" ]; then
    UPTIME=$(ps -o etime= -p $PID 2>/dev/null | xargs)
    echo "✅ COLLECTOR RUNNING"
    echo "   PID: $PID | Uptime: $UPTIME"
else
    echo "❌ COLLECTOR NOT RUNNING"
    echo "   Start with: caffeinate -i python run_collector.py &"
fi

echo ""
echo "════════════════════════════════════════════════════"
echo "  DATABASE STATS"
echo "════════════════════════════════════════════════════"
python scripts/init_db.py --stats 2>&1 | grep -E "rows|empty|Total"

echo ""
echo "════════════════════════════════════════════════════"
echo "  RECENT LOGS (last 15 lines)"
echo "════════════════════════════════════════════════════"
tail -15 collector.log 2>/dev/null || echo "No log file found"

echo ""
echo "════════════════════════════════════════════════════"
echo "  COMMANDS"
echo "════════════════════════════════════════════════════"
echo "  Follow live:   tail -f collector.log"
echo "  DB console:    http://localhost:9000"
echo "  Stop:          pkill -f 'python run_collector.py'"
echo ""

# If -f flag, follow logs
if [ "$1" = "-f" ]; then
    echo "Following live logs (Ctrl+C to stop)..."
    echo ""
    tail -f collector.log
fi
