"""Publish Graphify node-link JSON and read it back via HydraDB HTTP Cypher."""

import argparse
import asyncio
import base64
import hashlib
import http.client
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote, urlsplit
from uuid import uuid4


_NODES = """
UNWIND $rows AS row MERGE (n {id:row.vertex})
SET n:GraphifyNode, n.part=row.part, n.node_id=row.node_id,
    n.name=row.name, n.source_file=row.source_file, n.data=row.data, n.run=row.run
"""
_LINKS = """
UNWIND $rows AS row
MATCH (a:GraphifyNode {id:row.src})
MATCH (b:GraphifyNode {id:row.dst})
MERGE (a)-[r:GRAPHIFY {id:row.edge}]->(b)
SET r.relation=row.relation, r.data=row.data, r.run=row.run
"""
_SEARCH = """
MATCH (n:GraphifyNode {part:$part})
WHERE toLower(n.name) CONTAINS $term OR toLower(n.node_id) CONTAINS $term
RETURN n.data AS node LIMIT $limit
"""
# Matched by ID alone: a label or property here makes the engine scan every node.
_OUTGOING = """
MATCH (n {id:$id})-[r:GRAPHIFY]->(m)
RETURN n.data AS source, r.data AS edge, m.data AS target LIMIT $limit
"""
_INCOMING = """
MATCH (n {id:$id})<-[r:GRAPHIFY]-(m)
RETURN m.data AS source, r.data AS edge, n.data AS target LIMIT $limit
"""
_COUNT = "MATCH (n:GraphifyNode {part:$part}) RETURN count(n) AS nodes"
_STALE_LINKS = """
UNWIND $ids AS id
MATCH (n {id:id})-[r:GRAPHIFY]->()
WHERE r.run <> $run
DELETE r
"""
_STALE_NODES = """
MATCH (n:GraphifyNode {part:$part})
WHERE n.run <> $run
WITH n LIMIT 500
DETACH DELETE n
RETURN count(n) AS removed
"""
_LIST = "MATCH (p:GraphifyProject) RETURN p.repo AS repo, p.nodes AS nodes, p.indexing AS indexing"
_STATUS = "MATCH (p {id:$id}) RETURN p.repo AS repo, p.nodes AS nodes, p.indexing AS indexing"
_SET_NODES = """
UNWIND $rows AS row MERGE (p {id:row.vertex})
SET p:GraphifyProject, p.repo=row.repo, p.nodes=row.nodes
"""
_SET_INDEXING = """
UNWIND $rows AS row MERGE (p {id:row.vertex})
SET p:GraphifyProject, p.repo=row.repo, p.indexing=row.indexing
"""
# A query may read 100,000 rows. Reading the nodes in parts keeps larger repos searchable.
_PARTS = 8
_WRITERS = defaultdict(threading.Lock)


def _required(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Set {name}")
    return value


def _code(response):
    try:
        return json.load(response)["error"]["code"]
    except (ValueError, KeyError, TypeError):
        return "unknown error"


def _batches(records):
    batch, size = [], 0
    for record in records:
        length = len(json.dumps(record))
        if batch and (len(batch) == 250 or size + length > 512 * 1024):
            yield batch
            batch, size = [], 0
        batch.append(record)
        size += length
    if batch:
        yield batch


def _id(*parts):
    raw = json.dumps(parts, separators=(",", ":"), sort_keys=True).encode()
    return int.from_bytes(hashlib.sha256(raw).digest()[:8], "big") >> 1


def _key(record, field):
    value = record.get(field) if isinstance(record, dict) else None
    if type(value) not in (int, str) or not str(value).strip():
        raise ValueError(f"Expected a nonempty string or integer for {field}")
    return str(value)


def _namespace(repo):
    name = base64.urlsafe_b64encode(repo.encode()).decode().rstrip("=")
    return os.getenv("HYDRADB_NAMESPACE", "default").replace("{repo}", name)


class HydraDB:
    def __init__(self, repo=None):
        self.url = urlsplit(_required("HYDRADB_URL"))
        if (
            self.url.scheme not in ("http", "https")
            or not self.url.hostname
            or self.url.username is not None
            or self.url.query
            or self.url.fragment
        ):
            raise ValueError("HYDRADB_URL must be an HTTP(S) base URL")
        graph = quote(os.getenv("HYDRADB_GRAPH", "default"), safe="")
        self.path = f"{self.url.path.rstrip('/')}/v1/graphs/{graph}/query"
        self.headers = {
            "Authorization": "Bearer " + _required("HYDRADB_TOKEN"),
            "Content-Type": "application/json",
        }
        self.cell = os.getenv("HYDRADB_CELL", "cell-0")
        self.repo = (repo or _required("GRAPHIFY_PROJECT")).lower()
        self.vertex = _id("graphify", self.repo)

    def index(self, source, scratch=None):
        with _WRITERS[self.repo]:
            self.status()
            return self._write(self._extract(source, scratch), replace=True)

    def _parts(self):
        return [f"{self.repo}:{part}" for part in range(_PARTS)]

    def repos(self):
        """Every repo that was published or queued, with the state of its index."""
        return self._projects(_LIST)

    def status(self):
        return next(iter(self._projects(_STATUS, id=self.vertex)), None)

    def _projects(self, query, **parameters):
        rows = self._query(query, namespace=_namespace("repos"), **parameters)
        return [
            {**row, "indexing": row["indexing"] and json.loads(row["indexing"])} for row in rows
        ]

    def track(self, **change):
        indexing = {**((self.status() or {}).get("indexing") or {}), **change}
        self._save(_SET_INDEXING, indexing=json.dumps(indexing))

    def _save(self, query, **values):
        row = dict(vertex=self.vertex, repo=self.repo, **values)
        self._query(query, namespace=_namespace("repos"), rows=[row])

    def _extract(self, source, scratch):
        try:
            with tempfile.TemporaryDirectory(dir=scratch) as work:
                out = Path(work) / "graphify-out"
                env = {"PATH": os.defpath, "HOME": work, "GRAPHIFY_OUT": str(out)}
                if workers := os.getenv("GRAPHIFY_MAX_WORKERS"):
                    env["GRAPHIFY_MAX_WORKERS"] = workers
                subprocess.run(
                    [sys.executable, "-I", "-m", "graphify", "update", str(source)],
                    cwd=work,
                    env=env,
                    check=True,
                    timeout=10800,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                return json.loads((out / "graph.json").read_text(encoding="utf-8"))
        except (subprocess.SubprocessError, OSError, ValueError) as exc:
            output = exc.output if isinstance(exc, subprocess.CalledProcessError) else str(exc)
            raise RuntimeError(f"Graphify extraction failed: {output.strip()[-500:]}") from exc

    def _query(self, query, namespace=None, **parameters):
        headers = {**self.headers, "X-Graph-Namespace": namespace or _namespace(self.repo)}
        body = json.dumps(dict(cell_id=self.cell, query=query, parameters=parameters))
        connection = (
            http.client.HTTPSConnection
            if self.url.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = connection(self.url.hostname, self.url.port, timeout=60)
        try:
            conn.request("POST", self.path, body, headers)
            response = conn.getresponse()
            if response.status != 200:
                raise RuntimeError(
                    f"HydraDB query failed (HTTP {response.status}): {_code(response)}"
                )
            result = json.load(response)
            if result.get("error"):
                raise RuntimeError("HydraDB query failed")
            return [
                {name: cell.get("value") for name, cell in zip(result["columns"], row, strict=True)}
                for row in result["rows"]
            ]
        except (OSError, http.client.HTTPException, KeyError, ValueError, TypeError) as exc:
            raise RuntimeError("HydraDB unavailable or invalid response") from exc
        finally:
            conn.close()

    def _query_with_retries(self, query, **parameters):
        """For the writes of an index, which can take an hour. All of them can safely run twice."""
        for seconds in (1, 10, 60):
            try:
                return self._query(query, **parameters)
            except RuntimeError as exc:
                if "(HTTP 4" in str(exc):
                    raise
                time.sleep(seconds)
        return self._query(query, **parameters)

    def publish(self, graph):
        writer = _WRITERS[self.repo]
        if not writer.acquire(blocking=False):
            raise RuntimeError("Another index or publish of this repo is running")
        try:
            return self._write(graph)
        finally:
            writer.release()

    def _write(self, graph, replace=False):
        if not isinstance(graph, dict) or not isinstance(graph.get("nodes"), list):
            raise ValueError("Expected a graph with a nodes list")
        links = graph.get("links", graph.get("edges", []))
        if not isinstance(links, list):
            raise ValueError("Expected a links or edges list")
        if replace and not graph["nodes"]:
            raise ValueError("The new graph is empty; keeping the current one")
        run = uuid4().hex
        vertices = {}
        nodes = []
        edges = []
        for node in graph["nodes"]:
            key = _key(node, "id")
            if key in vertices:
                raise ValueError("Duplicate Graphify node ID")
            vertices[key] = _id("graphify", self.repo, key)
            nodes.append(
                dict(
                    vertex=vertices[key],
                    part=f"{self.repo}:{vertices[key] % _PARTS}",
                    node_id=key,
                    name=str(node.get("label") or key),
                    source_file=str(node.get("source_file") or ""),
                    data=json.dumps(node, allow_nan=False),
                    run=run,
                )
            )
        for link in links:
            src, dst = _key(link, "source"), _key(link, "target")
            if src not in vertices or dst not in vertices:
                raise ValueError("Each edge endpoint must be in nodes")
            relation = str(link.get("relation") or "related")
            edges.append(
                dict(
                    src=vertices[src],
                    dst=vertices[dst],
                    relation=relation,
                    edge=_id("graphify", self.repo, src, dst, relation, link.get("key")),
                    data=json.dumps(link, allow_nan=False),
                    run=run,
                )
            )
        for statement, records in ((_NODES, nodes), (_LINKS, edges)):
            for rows in _batches(records):
                self._query_with_retries(statement, rows=rows)
        if replace:
            ids = list(vertices.values())
            for start in range(0, len(ids), 250):
                self._query_with_retries(_STALE_LINKS, ids=ids[start : start + 250], run=run)
            for part in self._parts():
                while self._query_with_retries(_STALE_NODES, part=part, run=run)[0]["removed"]:
                    pass
        stored = sum(self._query(_COUNT, part=part)[0]["nodes"] for part in self._parts())
        self._save(_SET_NODES, nodes=stored)
        return {"repo": self.repo, "nodes": len(nodes), "links": len(edges)}

    def read(self, tool, limit=20, **args):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        if tool == "search_nodes":
            term = args["term"].lower()
            with ThreadPoolExecutor(_PARTS) as pool:
                found = pool.map(
                    lambda part: self._query(_SEARCH, part=part, term=term, limit=limit),
                    self._parts(),
                )
            rows = [row for part in found for row in part][:limit]
        elif tool == "neighbors":
            vertex = _id("graphify", self.repo, args["node_id"])
            rows = self._query(_OUTGOING, id=vertex, limit=limit)
            rows += self._query(_INCOMING, id=vertex, limit=limit)
        else:
            raise ValueError("Unknown tool")
        return [{name: json.loads(value) for name, value in row.items()} for row in rows]


def build_app(host, port):
    from mcp import types
    from mcp.server import Server

    from graphify.hydradb_indexer import Indexer
    from graphify.serve import _build_http_app

    token = _required("MCP_TOKEN")
    db = HydraDB("repos")
    prefix = os.getenv("GIT_URL_PREFIX")
    indexer = Indexer(prefix) if prefix else None
    if indexer:
        indexer.start()
    limit = {"type": "integer", "minimum": 1, "maximum": 100, "default": 20}
    empty = {"type": "object", "properties": {}, "additionalProperties": False}

    repo = {"type": "string", "description": "A repo from graph_status"}

    def tool(name, description, field, schema, **optional):
        return types.Tool(
            name=name,
            description=description,
            inputSchema={
                "type": "object",
                "properties": {"repo": repo, field: schema, **optional},
                "required": ["repo", field],
                "additionalProperties": False,
            },
        )

    async def tools():
        available = [
            tool(
                "publish_graph",
                "Upsert Graphify graph.json nodes and links into the graph of a repo.",
                "graph",
                {
                    "type": "object",
                    "required": ["nodes"],
                    "properties": {
                        "nodes": {"type": "array", "items": {"type": "object"}},
                        "links": {"type": "array", "items": {"type": "object"}},
                    },
                },
            ),
            tool(
                "search_nodes",
                "Search the labels and IDs of a repo (case insensitive).",
                "term",
                {"type": "string"},
                limit=limit,
            ),
            tool(
                "neighbors",
                "Return up to limit outgoing and limit incoming links, with both nodes, for an exact ID.",
                "node_id",
                {"type": "string"},
                limit=limit,
            ),
            types.Tool(
                name="graph_status",
                description="The indexed repos, with their node count and the state of the last index of each.",
                inputSchema=empty,
            ),
        ]
        if indexer:
            names = {
                "type": "array",
                "items": {"type": "string"},
                "minItems": 1,
                "maxItems": 50,
                "description": 'Names without the owner, like ["api", "web"]',
            }
            available.append(
                types.Tool(
                    name="graph_index",
                    description=f"Index repos of {prefix} in the background, one after the other, "
                    "and keep them up to date. Adds new repos and rebuilds known ones. Follow it "
                    "with graph_status.",
                    inputSchema={
                        "type": "object",
                        "properties": {"repos": names},
                        "required": ["repos"],
                        "additionalProperties": False,
                    },
                )
            )
        return available

    async def call(name, arguments):
        try:
            if name == "graph_status" and not arguments:
                result = await asyncio.to_thread(db.repos)
            elif name == "graph_index" and indexer:
                await asyncio.to_thread(indexer.add, arguments["repos"])
                result = await asyncio.to_thread(db.repos)
            else:
                target = HydraDB(_key(arguments, "repo"))
                arguments = {key: value for key, value in arguments.items() if key != "repo"}
                if name == "publish_graph":
                    result = await asyncio.to_thread(target.publish, arguments["graph"])
                else:
                    result = await asyncio.to_thread(target.read, name, **arguments)
            return types.CallToolResult(
                content=[types.TextContent(type="text", text=json.dumps(result))]
            )
        except (RuntimeError, ValueError, KeyError, TypeError, AttributeError) as exc:
            message = (
                str(exc)
                if isinstance(exc, (RuntimeError, ValueError))
                else "Invalid tool arguments"
            )
            return types.CallToolResult(
                isError=True, content=[types.TextContent(type="text", text=message)]
            )

    if hasattr(Server, "list_tools"):
        server = Server("graphify-hydradb")
        server.list_tools()(tools)
        server.call_tool()(call)
    else:

        async def on_list(ctx, params):
            return types.ListToolsResult(tools=await tools())

        async def on_call(ctx, params):
            return await call(params.name, dict(params.arguments or {}))

        server = Server(
            "graphify-hydradb", version="1", on_list_tools=on_list, on_call_tool=on_call
        )

    return _build_http_app(
        "", server=server, host=host, port=port, api_key=token, stateless=True, json_response=True
    )


def main(argv):
    parser = argparse.ArgumentParser(prog="graphify hydradb")
    commands = parser.add_subparsers(dest="command", required=True)
    index = commands.add_parser("index")
    index.add_argument("source", nargs="?", type=Path, default=Path("."))
    publish = commands.add_parser("publish")
    publish.add_argument("graph", nargs="?", type=Path, default=Path("graphify-out/graph.json"))
    serve = commands.add_parser("serve")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", default=8080, type=int)
    args = parser.parse_args(argv)
    try:
        if args.command == "publish":
            print(json.dumps(HydraDB().publish(json.loads(args.graph.read_text(encoding="utf-8")))))
        elif args.command == "index":
            print(json.dumps(HydraDB().index(args.source.resolve(strict=True))))
        else:
            import uvicorn

            uvicorn.run(build_app(args.host, args.port), host=args.host, port=args.port)
    except ImportError:
        parser.error('Serving requires pip install ".[mcp]"')
    except (ValueError, RuntimeError, OSError) as exc:
        parser.error(str(exc))
