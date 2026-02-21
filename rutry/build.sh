#!/bin/bash
set -e

docker stop rutry-server 2>/dev/null || true
docker build -t rutry .
