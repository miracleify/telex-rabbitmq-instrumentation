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

WORKERS=(
    "main_queue:$MAIN_QUEUE_CONCURRENCY:$MAIN_QUEUE"
    "processed_intervals:$PROCESSED_INTERVALS_QUEUE_CONCURRENCY:$PROCESSED_INTERVALS_QUEUE"
    "direct_message:$DIRECT_MESSAGE_QUEUE_CONCURRENCY:$DIRECT_MESSAGE_QUEUE"
)

start_celery() {
    cd telex_queue_processor

    for worker in "${WORKERS[@]}"; do
        IFS=":" read -r name concurrency queue <<< "$worker"
        echo "Starting $name Celery worker..."
        setsid celery -A main worker -P eventlet -c "$concurrency" -Q "$queue" --loglevel=INFO --hostname=${WORKER_NAME}_$name &
        PID=$!
        echo $PID > "/tmp/telex_queue_processor_celery_${name}_worker.pid"
        echo "Celery $name worker PID: $PID"
    done

    if [ -z "$NO_BEAT" ]; then
        echo "Starting Celery beat..."
        setsid celery -A main beat --loglevel=INFO &
        BEAT_PID=$!
        echo $BEAT_PID > /tmp/telex_queue_processor_celery_beat.pid
        echo "Celery beat PID: $BEAT_PID"
    else
        echo "NO_BEAT is set. Skipping Celery beat startup."
    fi

    echo "Starting Flower on port 8470..."
    setsid celery -A main flower --port=8470 &
    FLOWER_PID=$!
    echo $FLOWER_PID > /tmp/telex_queue_processor_celery_flower.pid
    echo "Flower PID: $FLOWER_PID"
}

stop_celery() {
    for worker in "${WORKERS[@]}"; do
        IFS=":" read -r name _ <<< "$worker"
        PID_FILE="/tmp/telex_queue_processor_celery_${name}_worker.pid"
        if [ -f "$PID_FILE" ]; then
            WORKER_PID=$(cat "$PID_FILE")
            echo "Stopping Celery $name worker (PID: $WORKER_PID)..."
            kill $WORKER_PID
            rm "$PID_FILE"
            while ps -p $WORKER_PID > /dev/null; do sleep 1; done
        fi
    done

    if [ -f /tmp/telex_queue_processor_celery_beat.pid ]; then
        BEAT_PID=$(cat /tmp/telex_queue_processor_celery_beat.pid)
        echo "Stopping Celery beat (PID: $BEAT_PID)..."
        kill $BEAT_PID
        rm /tmp/telex_queue_processor_celery_beat.pid
        while ps -p $BEAT_PID > /dev/null; do sleep 1; done
    fi

    if [ -f /tmp/telex_queue_processor_celery_flower.pid ]; then
        FLOWER_PID=$(cat /tmp/telex_queue_processor_celery_flower.pid)
        echo "Stopping Flower (PID: $FLOWER_PID)..."
        kill $FLOWER_PID
        rm /tmp/telex_queue_processor_celery_flower.pid
        while ps -p $FLOWER_PID > /dev/null; do sleep 1; done
    fi

    echo "Stopped Celery processes and Flower."
}

status_celery() {
    for worker in "${WORKERS[@]}"; do
        IFS=":" read -r name _ <<< "$worker"
        PID_FILE="/tmp/telex_queue_processor_celery_${name}_worker.pid"
        if [ -f "$PID_FILE" ]; then
            WORKER_PID=$(cat "$PID_FILE")
            if ps -p $WORKER_PID > /dev/null; then
                echo "Celery $name worker is running (PID: $WORKER_PID)"
            else
                echo "Celery $name worker is not running"
            fi
        else
            echo "Celery $name worker is not running"
        fi
    done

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

    if [ -f /tmp/telex_queue_processor_celery_flower.pid ]; then
        FLOWER_PID=$(cat /tmp/telex_queue_processor_celery_flower.pid)
        if ps -p $FLOWER_PID > /dev/null; then
            echo "Flower is running on port 8470 (PID: $FLOWER_PID)"
        else
            echo "Flower is not running"
        fi
    else
        echo "Flower is not running"
    fi
}

restart_celery() {
    echo "Restarting Celery and Flower..."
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
