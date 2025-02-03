#!/bin/bash

cd "$(git rev-parse --show-top-level)"

source .venv/bin/activate

pip install -r requirements.txt