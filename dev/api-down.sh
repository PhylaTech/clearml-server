#!/bin/sh
# Remove the apiserver container started by api-up.sh (same CLEARML_DEV_PORT or CLEARML_DEV_CONTAINER)
. "$(dirname "$0")/env.sh"
docker rm -f "$CLEARML_DEV_CONTAINER"
