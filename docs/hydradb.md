# Graphify with HydraDB

Generate a graph where the source lives. Either publish the resulting JSON from
that machine or send it to the authenticated MCP service. Reads go to HydraDB,
not a cached graph file. The existing local `graphify-mcp` command is unchanged.

## Generate and publish

From this checkout, install `pip install -e '.[mcp]'` (the publisher alone
needs only `pip install -e .`). For local testing, start the
[HydraDB Docker quickstart](https://github.com/hydra-db/hydradb#readme)
in a separate directory. These examples use its HTTP endpoint and token file.
Use a dedicated test graph: publishing writes persistent data.

```sh
export HYDRADB_URL=http://127.0.0.1:8443
export HYDRADB_TOKEN="$(cat /path/to/.hydradb/auth-token)"
export GRAPHIFY_PROJECT=example-repo
cd /path/to/example-repo
graphify update .
graphify hydradb publish graphify-out/graph.json
```

`publish` defaults to `graphify-out/graph.json`. You can also use the file
produced by `graphify extract`. Check that labels, paths and metadata can
leave the machine before uploading; complete node and link records are sent.

`HYDRADB_URL` is the base URL, not the query endpoint. Optional overrides:
`HYDRADB_GRAPH=default`, `HYDRADB_NAMESPACE=default`, `HYDRADB_CELL=cell-0`.
Requests POST parameterized Cypher to `/v1/graphs/<graph>/query` with a bearer
token, `X-Graph-Namespace` and a JSON body containing `cell_id`, `query` and
`parameters`. Use HTTPS outside a trusted local network.

Nodes are `:GraphifyNode` with `project`, `node_id`, `name`, `source_file` and
`data` (JSON). Directed `:GRAPHIFY` relationships store `relation` and `data`.
Numeric IDs use 63 bits of SHA-256 over the project and node ID, or project,
source, target, relation and optional multigraph key. Node IDs are normalized to
strings. `links` and `edges` are accepted; graph-level metadata, hyperedges and
reports are not imported. All endpoints must be present in the submitted nodes.

Publishing performs upserts, **not snapshot replacement**. Batches of 250
records commit independently, nodes first. Retry the same file after a failure;
unchanged IDs merge. Counts report submitted records. Removed nodes and edges
remain; [source indexing](#optional-source-indexing) removes them. Use a dedicated
database graph for isolation: project names scope IDs and reads, not permissions.

## Streamable HTTP MCP

Set the same database variables on the service and generate an independent
secret for trusted clients:

```sh
export MCP_TOKEN="$(openssl rand -hex 32)"
graphify hydradb serve --host 127.0.0.1 --port 8080
```

Configure the client's Streamable HTTP URL as `http://127.0.0.1:8080/mcp`
and set `Authorization: Bearer <MCP_TOKEN>` using its secret store. Missing
or blank server tokens prevent startup. All authorized callers can read and
write this project. No arbitrary Cypher, filesystem paths, or database credentials
are accepted as tool arguments.

| Tool | Example arguments |
| --- | --- |
| `publish_graph` | `{"graph":{"nodes":[{"id":"a","label":"Alpha"},{"id":"b","label":"Beta"}],"links":[{"source":"a","target":"b","relation":"calls"}]}}` |
| `graph_index` | `{}` — start rebuilding the project from the configured source (opt-in only) |
| `graph_status` | `{}` — node count and the state of the last `graph_index` |
| `search_nodes` | `{"term":"alpha","limit":10}` — case-insensitive substring of label or ID |
| `neighbors` | `{"node_id":"a"}` — up to `limit` edges in each direction, with both nodes |

Reads default to 20 results, maximum 100. A tool call is limited to 4 MiB; use the
CLI to publish a larger file. To verify the database and MCP together against a disposable node,
set `HYDRADB_URL` and `HYDRADB_TOKEN`, then run
`GRAPHIFY_TEST_HYDRADB=1 python -m pytest tests/test_hydradb.py` from the
checkout. The test writes a new random project.

For DataFusion, use a current graph-node built with `datafusion-cypher-engine`
and start it with `GRAPH_CYPHER_ENGINE=datafusion`. Verify the configured and
effective engine in the admin `/metrics` response before testing. The public
v0.6.0 image defaults to another engine; its DataFusion mode lacks the required
batch mutation support.

## Optional source indexing

Set `HYDRADB_SOURCE` to an **absolute trusted checkout directory** before
starting the service to enable `graph_index`. The tool takes no arguments.
Leave it unset to disable server-side generation. To perform the same operation
locally without MCP:

```sh
export HYDRADB_SOURCE=/absolute/path/to/example-repo
graphify hydradb index
```

Both run a fresh `graphify update` (AST-only, no LLM) using an isolated Python
process, temporary output and a 30-minute extraction timeout, then publish the
generated graph and remove the project's nodes and edges that are no longer in it.
No database or MCP tokens are passed to the extractor.

The project is updated in place, so reads during an index can mix old and new
nodes. An index that is interrupted stays mixed until the next one finishes. Only
one index or publish runs per server process.

`graph_index` returns immediately and works in the background; `graph_status`
reports `running`, `done` or `failed` with the error. That state lives in memory,
so run one replica. The process needs temporary disk space. Extraction starts one
worker per host CPU, which a container memory limit may not fit: set
`GRAPHIFY_MAX_WORKERS` there.

Use a read-only mount visible to UID 10001 and grant access only to trusted
clients: each can trigger a full scan and see the published graph. For Kubernetes
provision a `graphify-source` PVC containing the checkout and use
`kubectl apply -k deploy/hydradb` instead of applying the base YAML below.
This mounts it read-only at `/source` and enables `graph_index`.
The service never fetches or updates the checkout.

## Docker on Linux (local or EC2)

From the checkout with the variables above exported, the simplest way to reach
a loopback-only Docker quickstart on Linux is host networking:

```sh
docker build -t graphify-hydradb:local -f deploy/hydradb/Dockerfile .
docker run --rm --network host \
  -e HYDRADB_URL -e HYDRADB_TOKEN -e GRAPHIFY_PROJECT -e MCP_TOKEN \
  graphify-hydradb:local serve --host 127.0.0.1
```

Alternatively, with a database URL **reachable from the container** (not
`127.0.0.1`), use Compose:

```sh
docker compose -f deploy/hydradb/compose.yaml up --build -d
docker compose -f deploy/hydradb/compose.yaml logs graphify
```

For optional indexing, use this instead with `HYDRADB_SOURCE` set to the
absolute host checkout. The override mounts it read-only at `/source`.

```sh
docker compose -f deploy/hydradb/compose.yaml \
  -f deploy/hydradb/compose.index.yaml up --build -d
```

On EC2 use a private database endpoint. Inject the environment from a secret
manager, put a TLS reverse proxy on the same host in front of `127.0.0.1:8080`,
preserve `Authorization` and `/mcp`, and restrict inbound HTTPS to intended clients.
Keep 8080 and database ports closed in the security group. Set request size and
timeout limits on the proxy. Stop with `docker compose -f deploy/hydradb/compose.yaml down`.

## Kubernetes

Push the image to your registry and replace `graphify-hydradb:local` in
`deploy/hydradb/kubernetes.yaml` with its immutable image reference.
Provision a Secret named `graphify-hydradb` in the target namespace using a
secret manager or a protected, untracked `KEY=value` file containing
`HYDRADB_URL`, `HYDRADB_TOKEN`, `GRAPHIFY_PROJECT`, `MCP_TOKEN` and any overrides.

```sh
kubectl create secret generic graphify-hydradb --from-env-file=/secure/graphify.env
kubectl apply -f deploy/hydradb/kubernetes.yaml
kubectl rollout status deployment/graphify-hydradb
kubectl port-forward service/graphify-hydradb 8080:8080
```

The Service is cluster-only. Use an access-controlled HTTPS ingress for remote
clients. TCP probes check the server socket; call `graph_status` to check
database connectivity. If the database certificate comes from a private CA, mount
the CA and set `SSL_CERT_FILE` to its path. Restart the Deployment after rotating secrets.
