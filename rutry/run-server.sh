#!/bin/bash
set -e
docker run -d --rm --name rutry-server -p 8080:8080 --cpus=1 --memory=256m -e POLYGON_URL=ws://host.docker.internal:9090/ws rutry
docker stats rutry-server
