#!/bin/bash
set -e

docker stop gotry-server 2>/dev/null || true
docker build -t gotry .
