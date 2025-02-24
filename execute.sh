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

    echo "Starting new_message Celery worker..."
    setsid celery -A main worker -P eventlet -c "$MAIN_QUEUE_CONCURRENCY" -Q "$MAIN_QUEUE" --loglevel=INFO --hostname=${WORKER_NAME}_main_queue &
    MAIN_WORKER_PID=$!

    echo "Starting processed_intervals Celery worker..."
    setsid celery -A main worker -P eventlet -c "$PROCESSED_INTERVALS_QUEUE_CONCURRENCY" -Q "$PROCESSED_INTERVALS_QUEUE" --loglevel=INFO --hostname=${WORKER_NAME}_processed_intervals_queue &
    PROCESSED_INTERVAL_WORKER_PID=$!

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

    echo $MAIN_WORKER_PID > /tmp/telex_queue_processor_celery_main_worker.pid
    echo $PROCESSED_INTERVAL_WORKER_PID > /tmp/telex_queue_processor_celery_processed_intervals_worker.pid
    echo $FLOWER_PID > /tmp/telex_queue_processor_celery_flower.pid

    echo "Celery main worker PID: $MAIN_WORKER_PID"
    echo "Celery processed interval worker PID: $PROCESSED_INTERVAL_WORKER_PID"
    echo "Flower PID: $FLOWER_PID"
}

stop_celery() {
    if [ -f /tmp/telex_queue_processor_celery_main_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_main_worker.pid)
        echo "Stopping Celery main worker (PID: $WORKER_PID)..."
        kill $WORKER_PID
        rm /tmp/telex_queue_processor_celery_main_worker.pid
        while ps -p $WORKER_PID > /dev/null; do sleep 1; done
    fi

    if [ -f /tmp/telex_queue_processor_celery_processed_intervals_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_processed_intervals_worker.pid)
        echo "Stopping Celery processed intervals worker (PID: $WORKER_PID)..."
        kill $WORKER_PID
        rm /tmp/telex_queue_processor_celery_processed_intervals_worker.pid
        while ps -p $WORKER_PID > /dev/null; do sleep 1; done
    fi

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
    if [ -f /tmp/telex_queue_processor_celery_main_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_main_worker.pid)
        if ps -p $WORKER_PID > /dev/null; then
            echo "Celery main worker is running (PID: $WORKER_PID)"
        else
            echo "Celery main worker is not running"
        fi
    else
        echo "Celery main worker is not running"
    fi

    if [ -f /tmp/telex_queue_processor_celery_processed_intervals_worker.pid ]; then
        WORKER_PID=$(cat /tmp/telex_queue_processor_celery_processed_intervals_worker.pid)
        if ps -p $WORKER_PID > /dev/null; then
            echo "Celery processed intervals worker is running (PID: $WORKER_PID)"
        else
            echo "Celery processed intervals worker is not running"
        fi
    else
        echo "Celery processed intervals worker is not running"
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
