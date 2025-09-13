#!/bin/bash
# Simple launcher for the iMessage → Email forwarder

# 1) Change this to your project directory:
cd "/Users/vishnudevireddy/Desktop/Projects/iMessages" || exit 1

# 2) Activate venv
source "venv/bin/activate"

# 3) Run the script in loop mode (the script will poll every POLL_SECONDS from .env)
exec python3 forwarder.py