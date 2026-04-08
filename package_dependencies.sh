#!/usr/bin/env bash
set -euo pipefail

mkdir -p wheels
python3 -m pip download --only-binary=:all: -d wheels paramiko stomp.py

echo "Downloaded wheel files into ./wheels"
echo "Upload these wheel files to S3 and reference them from your Glue job using --extra-py-files or supported Glue dependency options."
