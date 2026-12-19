# Running this checkout next to an existing server

These scripts start an apiserver built from this checkout against the mongo, elasticsearch and redis of a ClearML
server stack that is already running in Docker (for example from `docker/docker-compose.yml`, or a throwaway test
stack). The checkout is bind mounted over the code of the image, so no image build is needed. The containers of
the stack are never touched.

Requirements: Docker (the image `CLEARML_DEV_IMAGE` is pulled on first use, `linux/amd64`), `curl`, `python3` (standard
library only, for the sizing tools), a running stack, and API credentials of a user of that stack.

## Configuration

Everything is an environment variable with a default, see `env.sh`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `CLEARML_DEV_PORT` | `8009` | host port of this apiserver |
| `CLEARML_DEV_CONTAINER` | `clearml-dev-apiserver-<port>` | container name |
| `CLEARML_DEV_IMAGE` | `clearml/server:2.4.0` | image providing the runtime, use the release this checkout is based on |
| `CLEARML_DEV_NETWORK` | `clearml_backend` | Docker network of the stack (`docker network ls`) |
| `CLEARML_DEV_ELASTIC_HOST`, `CLEARML_DEV_MONGO_HOST`, `CLEARML_DEV_REDIS_HOST` | `elasticsearch`, `mongo`, `redis` | service names in that network |
| `CLEARML_DEV_LOGS` | `dev/logs` | apiserver log directory (git ignored) |
| `CLEARML_API_ACCESS_KEY`, `CLEARML_API_SECRET_KEY` | | credentials, or point `CLEARML_CONFIG_FILE` at an SDK config file containing them |

## Usage

```sh
export CLEARML_DEV_NETWORK=<stack network> CLEARML_CONFIG_FILE=<path to clearml.conf of that stack>
dev/api-up.sh                                           # waits until /debug.ping answers
dev/call.sh organization.get_storage_stats '{"top_entities":3, "refresh":true}'
dev/run-tests.sh                                        # tests of the storage stats endpoint
dev/run-tests.sh apiserver.tests.automated.test_organization   # any other module
dev/api-down.sh
```

Pick another `CLEARML_DEV_PORT` to run a second instance at the same time. Code changes need `dev/api-up.sh`
again, which recreates the container. The tests create their own projects and tasks and delete them afterwards, but
they run against the data of the stack, so use a stack you do not mind writing to.

The container writes generated files into the checkout (`apiserver/apierrors/errors/`, `apiserver/schema/services/_cache.json`),
they are git ignored. The new code is formatted with `black`. The repository has no lint configuration of its own.

## Sizing the storage stats endpoint

Both tools use only the Python standard library and refuse a server that is not on localhost. `--url` is the host port of
any apiserver of the stack (the stack's own, usually 8008, or the one started above, `CLEARML_DEV_PORT`) and `--es` is the
host port Elasticsearch is published on (add `ports` for 9200 to the stack if it is not). Set `CLEARML_CONFIG_FILE` as above.
Use `--project` on both tools to work in a project other than `scale-test`.

```sh
python3 dev/gen_workload.py --url http://localhost:8008 --events 250000 --tasks 300    # adds events to project scale-test
python3 dev/bench_storage_stats.py --url http://localhost:8009 --es http://localhost:9200
```

`gen_workload.py` can be run repeatedly to grow the project (about 600 to 1000 events per second on a laptop). The
benchmark prints the first cold call (Redis cache bypassed, includes whatever Elasticsearch has to redo after recent
writes), a repeated cold call, a cached call, and the Elasticsearch `took` of a composite and of a terms aggregation over the task
field (the endpoint uses terms) for comparison.
