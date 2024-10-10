#!/bin/bash

cd $(git rev-parse --show-toplevel)
source .venv/bin/activate
celery -A telex_queue_processor worker  --loglevel=INFO --concurrency=5

# celery -A telex_queue_processor worker -Q telex_webhook_requests --loglevel=INFO --concurrency=1 --detach

# celery -A telex_queue_processor worker --pool=prefork --concurrency=5 --autoscale=10,3 -l info
