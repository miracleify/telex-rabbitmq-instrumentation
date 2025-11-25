#!/bin/bash

# Get project root via Git
PROJECT_ROOT=$(git rev-parse --show-toplevel)

# Activate virtual environment
source "$PROJECT_ROOT/.venv/bin/activate"
cd telex_queue_processor

cp "$PROJECT_ROOT/telex_queue_processor/celerybeat-schedule" beat-schedule

# Run Python script inline
python - <<EOF
import shelve

with shelve.open('beat-schedule', flag='r') as db:
    for key in db.keys():
        print(key, "=>", db[key])
EOF

rm beat-schedule