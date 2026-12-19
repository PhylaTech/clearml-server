#!/bin/sh
# Start an apiserver from this checkout next to a running ClearML server stack, sharing its mongo, elasticsearch and
# redis. The checkout is bind mounted over the image code, so edits apply after ./api-up.sh again. Does not touch
# the containers of the stack.
. "$(dirname "$0")/env.sh"
mkdir -p "$CLEARML_DEV_LOGS"
docker rm -f "$CLEARML_DEV_CONTAINER" >/dev/null 2>&1
docker run -d --name "$CLEARML_DEV_CONTAINER" --platform linux/amd64 \
  --network "$CLEARML_DEV_NETWORK" -p "$CLEARML_DEV_PORT:8008" \
  -v "$REPO_DIR/apiserver:/opt/clearml/apiserver" \
  -v "$CLEARML_DEV_LOGS:/var/log/clearml" \
  -e CLEARML_ELASTIC_SERVICE_HOST="$CLEARML_DEV_ELASTIC_HOST" -e CLEARML_ELASTIC_SERVICE_PORT=9200 \
  -e CLEARML_MONGODB_SERVICE_HOST="$CLEARML_DEV_MONGO_HOST" -e CLEARML_MONGODB_SERVICE_PORT=27017 \
  -e CLEARML_REDIS_SERVICE_HOST="$CLEARML_DEV_REDIS_HOST" -e CLEARML_REDIS_SERVICE_PORT=6379 \
  -e CLEARML_SERVER_DEPLOYMENT_TYPE=linux \
  "$CLEARML_DEV_IMAGE" apiserver >/dev/null || exit 1
printf 'waiting for http://localhost:%s/debug.ping ' "$CLEARML_DEV_PORT"
for _ in $(seq 1 90); do
  if curl -sf "http://localhost:$CLEARML_DEV_PORT/debug.ping" >/dev/null; then echo up; exit 0; fi
  printf .; sleep 2
done
echo
echo "apiserver did not come up, see: docker logs $CLEARML_DEV_CONTAINER" >&2
exit 1
