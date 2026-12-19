#!/bin/sh
# usage: run-tests.sh [test module or case ...]   (default: apiserver.tests.automated.test_storage_stats)
# Runs the server integration tests in a container of the stack network against the apiserver started by api-up.sh.
. "$(dirname "$0")/env.sh"
dev_credentials || exit 1
[ $# -gt 0 ] || set -- apiserver.tests.automated.test_storage_stats
docker run --rm --platform linux/amd64 --network "$CLEARML_DEV_NETWORK" \
  -e SM_API_URL="http://$CLEARML_DEV_CONTAINER:8008" \
  -e SM_API_KEY="$CLEARML_API_ACCESS_KEY" -e SM_API_SECRET="$CLEARML_API_SECRET_KEY" \
  -e CLEARML_ELASTIC_SERVICE_HOST="$CLEARML_DEV_ELASTIC_HOST" -e CLEARML_ELASTIC_SERVICE_PORT=9200 \
  -e CLEARML_MONGODB_SERVICE_HOST="$CLEARML_DEV_MONGO_HOST" -e CLEARML_MONGODB_SERVICE_PORT=27017 \
  -e CLEARML_REDIS_SERVICE_HOST="$CLEARML_DEV_REDIS_HOST" -e CLEARML_REDIS_SERVICE_PORT=6379 \
  -v "$REPO_DIR/apiserver:/opt/clearml/apiserver" \
  -v "$CLEARML_DEV_LOGS:/var/log/clearml" \
  -w /opt/clearml --entrypoint python3 "$CLEARML_DEV_IMAGE" -m unittest -v "$@"
