# Shared settings for the dev scripts. Sourced, not executed. Every value can be overridden from the environment.
DEV_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_DIR=$(dirname "$DEV_DIR")

# Port on the host for the apiserver started from this checkout, and the container name derived from it
CLEARML_DEV_PORT=${CLEARML_DEV_PORT:-8009}
CLEARML_DEV_CONTAINER=${CLEARML_DEV_CONTAINER:-clearml-dev-apiserver-$CLEARML_DEV_PORT}
# Image providing the runtime and dependencies. Use the release this checkout is based on.
CLEARML_DEV_IMAGE=${CLEARML_DEV_IMAGE:-clearml/server:2.4.0}
# Docker network of a running ClearML server stack (mongo, elasticsearch and redis are reached through it)
# and the host names of those services inside that network
CLEARML_DEV_NETWORK=${CLEARML_DEV_NETWORK:-clearml_backend}
CLEARML_DEV_ELASTIC_HOST=${CLEARML_DEV_ELASTIC_HOST:-elasticsearch}
CLEARML_DEV_MONGO_HOST=${CLEARML_DEV_MONGO_HOST:-mongo}
CLEARML_DEV_REDIS_HOST=${CLEARML_DEV_REDIS_HOST:-redis}
# Where the apiserver writes its logs
CLEARML_DEV_LOGS=${CLEARML_DEV_LOGS:-$DEV_DIR/logs}

# API credentials of a user of that stack: either the two variables below, or the api.credentials section of
# the SDK config file named by CLEARML_CONFIG_FILE
dev_credentials() {
    if [ -z "$CLEARML_API_ACCESS_KEY" ] || [ -z "$CLEARML_API_SECRET_KEY" ]; then
        [ -f "$CLEARML_CONFIG_FILE" ] || {
            echo "set CLEARML_API_ACCESS_KEY and CLEARML_API_SECRET_KEY, or CLEARML_CONFIG_FILE" >&2
            return 1
        }
        CLEARML_API_ACCESS_KEY=$(grep -o 'access_key"\{0,1\}[: =]*"[^"]*' "$CLEARML_CONFIG_FILE" | head -1 | sed 's/.*"//')
        CLEARML_API_SECRET_KEY=$(grep -o 'secret_key"\{0,1\}[: =]*"[^"]*' "$CLEARML_CONFIG_FILE" | head -1 | sed 's/.*"//')
    fi
    [ -n "$CLEARML_API_ACCESS_KEY" ] && [ -n "$CLEARML_API_SECRET_KEY" ] || {
        echo "no credentials found" >&2
        return 1
    }
}
