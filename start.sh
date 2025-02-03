#!/bin/bash

cd $(git rev-parse --show-toplevel)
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

start_celery() {
    echo "Starting Celery worker..."
    celery -A telex_queue_processor worker --loglevel=INFO --concurrency=5 --hostname=${WORKER_NAME} &
    WORKER_PID=$!

    echo "Starting Celery beat..."
    celery -A telex_queue_processor beat --loglevel=INFO &
    BEAT_PID=$!

    echo "Celery worker PID: $WORKER_PID"
    echo "Celery beat PID: $BEAT_PID"

    # Wait for both processes to finish
    wait $WORKER_PID $BEAT_PID
}

stop_celery() {
    if [[ -n "$WORKER_PID" ]]; then
        echo "Stopping Celery worker (PID: $WORKER_PID)..."
        kill $WORKER_PID
    fi

    if [[ -n "$BEAT_PID" ]]; then
        echo "Stopping Celery beat (PID: $BEAT_PID)..."
        kill $BEAT_PID
    fi

    echo "Stopped Celery processes."
}

trap stop_celery SIGINT SIGTERM

start_celery

# celery -A telex_queue_processor worker -Q telex_webhook_requests --loglevel=INFO --concurrency=1 --detach
# celery -A telex_queue_processor worker --pool=prefork --concurrency=5 --autoscale=10,3 -l info
