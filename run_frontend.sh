#!/usr/bin/env bash
# Start every Milestone 5 node and the web frontend on http://127.0.0.1:8080
cd "$(dirname "$0")" && exec python3 -m src.frontend "$@"
