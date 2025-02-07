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

    echo "Celery worker PID: $WORKER_PID"
    echo "Celery beat PID: $BEAT_PID"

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
