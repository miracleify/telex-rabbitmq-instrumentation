#!/bin/bash

set -e  # Exit immediately if a command exits with a non-zero status

PROJECT_ROOT=$(git rev-parse --show-toplevel)
cd "$PROJECT_ROOT"

source .venv/bin/activate

# Detect if running on Windows
if [[ "$(uname -s)" == MINGW* || "$(uname -s)" == CYGWIN* || "$(uname -s)" == MSYS* ]]; then
    source .venv/Scripts/activate  # Windows activation
else
    source .venv/bin/activate  # Linux/Mac activation
fi

if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi

export PYTHONPATH="$PROJECT_ROOT"

start_celery() {
    cd telex_queue_processor

    echo "Starting Celery worker..."
    setsid celery -A main worker --loglevel=INFO --concurrency=5 --hostname=${WORKER_NAME} &
    WORKER_PID=$!

    echo "Starting Celery beat..."
    setsid celery -A main beat --loglevel=INFO &
    BEAT_PID=$!

    echo $WORKER_PID > /tmp/telex_queue_processor_celery_worker.pid
    echo $BEAT_PID > /tmp/telex_queue_processor_celery_beat.pid

    echo "Celery worker PID: $WORKER_PID"
    echo "Celery beat PID: $BEAT_PID"
}

stop_celery() {
    if [ -f /tmp/telex_queue_processor_celery_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_worker.pid)
        echo "Stopping Celery worker (PID: $WORKER_PID)..."
        kill $WORKER_PID
        rm /tmp/telex_queue_processor_celery_worker.pid

        while ps -p $WORKER_PID > /dev/null; do
            sleep 1
        done
    fi

    if [ -f /tmp/telex_queue_processor_celery_beat.pid ]; then
        BEAT_PID=$(cat /tmp/telex_queue_processor_celery_beat.pid)
        echo "Stopping Celery beat (PID: $BEAT_PID)..."
        kill $BEAT_PID
        rm /tmp/telex_queue_processor_celery_beat.pid

        while ps -p $BEAT_PID > /dev/null; do
            sleep 1
        done
    fi

    echo "Stopped Celery processes."
}

status_celery() {
    if [ -f /tmp/telex_queue_processor_celery_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_worker.pid)
        if ps -p $WORKER_PID > /dev/null; then
            echo "Celery worker is running (PID: $WORKER_PID)"
        else
            echo "Celery worker is not running"
        fi
    else
        echo "Celery worker is not running"
    fi

    if [ -f /tmp/telex_queue_processor_celery_beat.pid ]; then
        BEAT_PID=$(cat /tmp/telex_queue_processor_celery_beat.pid)
        if ps -p $BEAT_PID > /dev/null; then
            echo "Celery beat is running (PID: $BEAT_PID)"
        else
            echo "Celery beat is not running"
        fi
    else
        echo "Celery beat is not running"
    fi
}

restart_celery() {
    echo "Restarting Celery..."
    stop_celery
    start_celery
}

trap stop_celery SIGINT SIGTERM

case "$1" in
    start)
        start_celery
        ;;
    stop)
        stop_celery
        ;;
    status)
        status_celery
        ;;
    restart)
        restart_celery
        ;;
    *)
        echo "Usage: $0 {start|stop|status|restart}"
        exit 1
        ;;
esac
