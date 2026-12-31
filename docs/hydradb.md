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
`{repo}` in `HYDRADB_NAMESPACE` stands for the repo name in base64url, which gives
each repo its own namespace. The list of repos is then in the namespace of the name
`repos`. `GRAPHIFY_PROJECT` is the repo name for the CLI; names are lowercased.
Requests POST parameterized Cypher to `/v1/graphs/<graph>/query` with a bearer
token, `X-Graph-Namespace` and a JSON body containing `cell_id`, `query` and
`parameters`. Use HTTPS outside a trusted local network.

Nodes are `:GraphifyNode` with `part`, `node_id`, `name`, `source_file` and
`data` (JSON). `part` is the repo name and a number from 0 to 7: a search reads one
part per query, because the database stops a query at 100,000 rows. One
`:GraphifyProject` node per repo has its node count and the state of its index. Directed `:GRAPHIFY` relationships store `relation` and `data`.
Numeric IDs use 63 bits of SHA-256 over the repo and node ID, or repo,
source, target, relation and optional multigraph key. Node IDs are normalized to
strings. `links` and `edges` are accepted; graph-level metadata, hyperedges and
reports are not imported. All endpoints must be present in the submitted nodes.

Publishing performs upserts, **not snapshot replacement**. Batches of 250
records commit independently, nodes first. Retry the same file after a failure;
unchanged IDs merge. Counts report submitted records. Removed nodes and edges
remain; [indexing](#index-repos) removes them. Repo names scope IDs and reads, not
permissions.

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
write every repo. No arbitrary Cypher, filesystem paths, or database credentials
are accepted as tool arguments.

| Tool | Example arguments |
| --- | --- |
| `graph_index` | `{"repos":["api","web"]}`: add or rebuild up to 50 repos ([opt-in](#index-repos)) |
| `graph_status` | `{}`: every repo with its node count and the state of its last index |
| `search_nodes` | `{"repo":"api","term":"alpha","limit":10}`: case-insensitive substring of label or ID |
| `neighbors` | `{"repo":"api","node_id":"a"}`: up to `limit` edges in each direction, with both nodes |
| `publish_graph` | `{"repo":"api","graph":{"nodes":[{"id":"a","label":"Alpha"},{"id":"b","label":"Beta"}],"links":[{"source":"a","target":"b","relation":"calls"}]}}` |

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

## Index repos

Set `GIT_URL_PREFIX` before starting the service to enable `graph_index`. It takes
names of repos under that prefix and nothing else, so clients cannot choose another
host or a server path. Private repos also need `GIT_TOKEN`, a token that can read
their contents.

```sh
export GIT_URL_PREFIX=https://github.com/my-org/
export GIT_TOKEN=...
graphify hydradb serve
```

`graph_index` returns immediately. The server clones the default branch of one repo
after the other into its temporary directory, runs `graphify update` on it (AST-only,
no LLM) in an isolated Python process without any token, publishes the graph and
removes the nodes and edges that are no longer in it. `graph_status` reports `queued`,
`running`, `done` or `failed` with the error. Once a day the server rebuilds the repos
whose default branch moved and retries the failed ones. The list is in the database, so
a restarted server continues where it stopped. A repo that stops the server twice, most
likely because it needs more memory, is not tried again until its default branch moves
or a client calls `graph_index`. Run one replica.

A repo is updated in place, so reads during its index can mix old and new nodes. An
index that is interrupted stays mixed until the next one finishes. Nodes that were
published before they had a `part` are not searchable: use a new namespace and index again.

Extraction starts one worker per host CPU, which a container memory limit may not fit:
set `GRAPHIFY_MAX_WORKERS` there. The temporary directory has to hold the largest
checkout. Any authorized client can index and read every repo that `GIT_TOKEN` can
read under the prefix.

To index one local checkout without the service:

```sh
GRAPHIFY_PROJECT=example-repo graphify hydradb index /path/to/example-repo
```

## Docker on Linux (local or EC2)

From the checkout with the variables above exported, the simplest way to reach
a loopback-only Docker quickstart on Linux is host networking:

```sh
docker build -t graphify-hydradb:local -f deploy/hydradb/Dockerfile .
docker run --rm --network host \
  -e HYDRADB_URL -e HYDRADB_TOKEN -e MCP_TOKEN -e GIT_URL_PREFIX -e GIT_TOKEN \
  graphify-hydradb:local serve --host 127.0.0.1
```

Alternatively, with a database URL **reachable from the container** (not
`127.0.0.1`), use Compose:

```sh
docker compose -f deploy/hydradb/compose.yaml up --build -d
docker compose -f deploy/hydradb/compose.yaml logs graphify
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
`HYDRADB_URL`, `HYDRADB_TOKEN`, `MCP_TOKEN` and any overrides, `GIT_URL_PREFIX` and
`GIT_TOKEN` included.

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
