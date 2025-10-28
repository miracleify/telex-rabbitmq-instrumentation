#!/bin/bash

set -e  # Exit immediately on errors

PROJECT_ROOT=$(git rev-parse --show-toplevel)
cd "$PROJECT_ROOT"

# Activate virtual environment
if [[ "$(uname -s)" == MINGW* || "$(uname -s)" == CYGWIN* || "$(uname -s)" == MSYS* ]]; then
    source .venv/Scripts/activate  # Windows
else
    source .venv/bin/activate  # Linux/Mac
fi

# Load .env file if it exists
if [ -f .env ]; then
    export $(grep -v '^#' .env | xargs)
fi

export PYTHONPATH="$PROJECT_ROOT"
: "${APP_ENV:=dev}"  # Default to 'dev' if not set
PID_DIR="/tmp/telex_queue_processor/${APP_ENV}"
mkdir -p "$PID_DIR"

WORKERS=(
    "main_queue,$MAIN_QUEUE_MODULE,$MAIN_QUEUE_CONCURRENCY,$MAIN_QUEUE"
    "processed_intervals,$PROCESSED_INTERVALS_QUEUE_MODULE,$PROCESSED_INTERVALS_QUEUE_CONCURRENCY,$PROCESSED_INTERVALS_QUEUE"
    "direct_message,$DIRECT_MESSAGE_QUEUE_MODULE,$DIRECT_MESSAGE_QUEUE_CONCURRENCY,$DIRECT_MESSAGE_QUEUE"
    "dm_push_notifications,$PUSH_NOTIFICATION_QUEUE_MODULE,$PUSH_NOTIFICATION_QUEUE_CONCURRENCY,$PUSH_NOTIFICATION_QUEUE"
)

run_flower(){
    echo "Starting Flower on port 8470..."
    setsid celery -A main flower --port=8470 &
    FLOWER_PID=$!
    echo $FLOWER_PID > "$PID_DIR/celery_flower.pid"
    echo "Flower PID: $FLOWER_PID"
}

start_celery() {
    cd telex_queue_processor

    for worker in "${WORKERS[@]}"; do
        IFS="," read -r name module concurrency queue <<< "$worker"
        echo "Starting $name Celery worker..."
        setsid aio_celery worker $module -Q "$queue" -c "$concurrency" --loglevel=INFO &
        PID=$!
        echo $PID > "$PID_DIR/celery_${name}_worker.pid"
        echo "Celery $name worker PID: $PID"
    done

    if [ "$RUN_BEAT" == "1" ]; then
        echo "Starting Celery beat..."
        setsid celery -A main beat --loglevel=INFO &
        BEAT_PID=$!
        echo $BEAT_PID > "$PID_DIR/celery_beat.pid"
        echo "Celery beat PID: $BEAT_PID"
    else
        echo "RUN_BEAT is set as zero. Skipping Celery beat startup."
    fi

    # run_flower
}

stop_celery() {
    for worker in "${WORKERS[@]}"; do
        IFS=":" read -r name _ <<< "$worker"
        PID_FILE="$PID_DIR/celery_${name}_worker.pid"
        if [ -f "$PID_FILE" ]; then
            WORKER_PID=$(cat "$PID_FILE")
            echo "Stopping Celery $name worker (PID: $WORKER_PID)..."
            kill $WORKER_PID
            rm "$PID_FILE"
            while ps -p $WORKER_PID > /dev/null; do sleep 1; done
        fi
    done

    if [ -f "$PID_DIR/celery_beat.pid" ]; then
        BEAT_PID=$(cat "$PID_DIR/celery_beat.pid")
        echo "Stopping Celery beat (PID: $BEAT_PID)..."
        kill $BEAT_PID
        rm "$PID_DIR/celery_beat.pid"
        while ps -p $BEAT_PID > /dev/null; do sleep 1; done
    fi

    if [ -f "$PID_DIR/celery_flower.pid" ]; then
        FLOWER_PID=$(cat "$PID_DIR/celery_flower.pid")
        echo "Stopping Flower (PID: $FLOWER_PID)..."
        kill $FLOWER_PID
        rm "$PID_DIR/celery_flower.pid"
        while ps -p $FLOWER_PID > /dev/null; do sleep 1; done
    fi

    echo "Stopped Celery processes and Flower."
}

status_celery() {
    for worker in "${WORKERS[@]}"; do
        IFS=":" read -r name _ <<< "$worker"
        PID_FILE="$PID_DIR/celery_${name}_worker.pid"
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

    if [ -f "$PID_DIR/celery_beat.pid" ]; then
        BEAT_PID=$(cat "$PID_DIR/celery_beat.pid")
        if ps -p $BEAT_PID > /dev/null; then
            echo "Celery beat is running (PID: $BEAT_PID)"
        else
            echo "Celery beat is not running"
        fi
    else
        echo "Celery beat is not running"
    fi

    if [ -f "$PID_DIR/celery_flower.pid" ]; then
        FLOWER_PID=$(cat "$PID_DIR/celery_flower.pid")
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
