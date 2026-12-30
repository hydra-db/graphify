"""Publish Graphify node-link JSON and read it back via HydraDB HTTP Cypher."""

import argparse
import asyncio
import contextlib
import hashlib
import http.client
import json
import os
import subprocess
import sys
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlsplit
from uuid import uuid4


_NODES = """
UNWIND $rows AS row MERGE (n {id:row.vertex})
SET n:GraphifyNode, n.project=row.project, n.node_id=row.node_id,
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
MATCH (n:GraphifyNode)
WHERE n.project=$project AND
      (toLower(n.name) CONTAINS $term OR toLower(n.node_id) CONTAINS $term)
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
_COUNT = "MATCH (n:GraphifyNode) WHERE n.project=$project RETURN count(n) AS nodes"
_STALE_LINKS = """
UNWIND $ids AS id
MATCH (n {id:id})-[r:GRAPHIFY]->()
WHERE r.run <> $run
DELETE r
"""
_STALE_NODES = """
MATCH (n:GraphifyNode)
WHERE n.project=$project AND n.run <> $run
WITH n LIMIT 500
DETACH DELETE n
RETURN count(n) AS removed
"""


def _required(name):
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"Set {name}")
    return value


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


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


class HydraDB:
    def __init__(self):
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
            "X-Graph-Namespace": os.getenv("HYDRADB_NAMESPACE", "default"),
            "Content-Type": "application/json",
        }
        self.cell = os.getenv("HYDRADB_CELL", "cell-0")
        self.project = _required("GRAPHIFY_PROJECT")
        source = os.getenv("HYDRADB_SOURCE", "").strip()
        self.source = Path(source) if source else None
        if self.source and (not self.source.is_absolute() or not self.source.is_dir()):
            raise ValueError("HYDRADB_SOURCE must be an absolute directory")
        self._lock = threading.Lock()
        self.indexing = None

    def index(self):
        if self.source is None:
            raise ValueError("Set HYDRADB_SOURCE to enable indexing")
        with self._only_writer():
            self._query(_COUNT, project=self.project)
            return self._write(self._extract(), replace=True)

    @contextlib.contextmanager
    def _only_writer(self):
        if not self._lock.acquire(blocking=False):
            raise RuntimeError("Another index or publish is running")
        try:
            yield
        finally:
            self._lock.release()

    def _extract(self):
        try:
            with tempfile.TemporaryDirectory() as work:
                out = Path(work) / "graphify-out"
                env = {"PATH": os.defpath, "HOME": work, "GRAPHIFY_OUT": str(out)}
                if workers := os.getenv("GRAPHIFY_MAX_WORKERS"):
                    env["GRAPHIFY_MAX_WORKERS"] = workers
                subprocess.run(
                    [sys.executable, "-I", "-m", "graphify", "update", str(self.source.resolve())],
                    cwd=work,
                    env=env,
                    check=True,
                    timeout=1800,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                return json.loads((out / "graph.json").read_text(encoding="utf-8"))
        except (subprocess.SubprocessError, OSError, ValueError) as exc:
            output = exc.output if isinstance(exc, subprocess.CalledProcessError) else str(exc)
            raise RuntimeError(f"Graphify extraction failed: {output.strip()[-500:]}") from exc

    def start_index(self):
        if self.indexing and self.indexing["state"] == "running":
            raise RuntimeError("Indexing is already in progress")
        self.indexing = {"state": "running", "started_at": _now()}
        threading.Thread(target=self._index_in_background, daemon=True).start()
        return {"indexing": self.indexing}

    def _index_in_background(self):
        try:
            outcome = {"state": "done", **self.index()}
        except Exception as exc:
            print(f"Index failed: {exc}", file=sys.stderr, flush=True)
            outcome = {"state": "failed", "error": str(exc)}
        self.indexing = {**self.indexing, **outcome, "finished_at": _now()}

    def status(self):
        [counts] = self._query(_COUNT, project=self.project)
        return {"project": self.project, **counts, "indexing": self.indexing}

    def _query(self, query, **parameters):
        body = json.dumps(dict(cell_id=self.cell, query=query, parameters=parameters))
        connection = (
            http.client.HTTPSConnection
            if self.url.scheme == "https"
            else http.client.HTTPConnection
        )
        conn = connection(self.url.hostname, self.url.port, timeout=60)
        try:
            conn.request("POST", self.path, body, self.headers)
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

    def publish(self, graph):
        with self._only_writer():
            return self._write(graph)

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
            vertices[key] = _id("graphify", self.project, key)
            nodes.append(
                dict(
                    vertex=vertices[key],
                    project=self.project,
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
                    edge=_id("graphify", self.project, src, dst, relation, link.get("key")),
                    data=json.dumps(link, allow_nan=False),
                    run=run,
                )
            )
        for statement, records in ((_NODES, nodes), (_LINKS, edges)):
            for rows in _batches(records):
                self._query(statement, rows=rows)
        if replace:
            ids = list(vertices.values())
            for start in range(0, len(ids), 250):
                self._query(_STALE_LINKS, ids=ids[start : start + 250], run=run)
            while self._query(_STALE_NODES, project=self.project, run=run)[0]["removed"]:
                pass
        return {"project": self.project, "nodes": len(nodes), "links": len(edges)}

    def read(self, tool, limit=20, **args):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be between 1 and 100")
        if tool == "search_nodes":
            rows = self._query(
                _SEARCH, project=self.project, term=args["term"].lower(), limit=limit
            )
        elif tool == "neighbors":
            vertex = _id("graphify", self.project, args["node_id"])
            rows = self._query(_OUTGOING, id=vertex, limit=limit)
            rows += self._query(_INCOMING, id=vertex, limit=limit)
        else:
            raise ValueError("Unknown tool")
        return [{name: json.loads(value) for name, value in row.items()} for row in rows]


def build_app(host, port):
    from mcp import types
    from mcp.server import Server

    from graphify.serve import _build_http_app

    token = _required("MCP_TOKEN")
    db = HydraDB()
    limit = {"type": "integer", "minimum": 1, "maximum": 100, "default": 20}
    empty = {"type": "object", "properties": {}, "additionalProperties": False}

    def tool(name, description, field, schema, **optional):
        return types.Tool(
            name=name,
            description=description,
            inputSchema={
                "type": "object",
                "properties": {field: schema, **optional},
                "required": [field],
                "additionalProperties": False,
            },
        )

    async def tools():
        available = [
            tool(
                "publish_graph",
                "Upsert Graphify graph.json nodes and links into the configured project.",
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
                "Search labels and IDs (case insensitive).",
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
                description="Node count of the project and the state of the last graph_index call.",
                inputSchema=empty,
            ),
        ]
        if db.source:
            available.append(
                types.Tool(
                    name="graph_index",
                    description="Start rebuilding the code graph of the configured source directory in "
                    "the background. Follow it with graph_status.",
                    inputSchema=empty,
                )
            )
        return available

    async def call(name, arguments):
        try:
            if name == "publish_graph":
                result = await asyncio.to_thread(db.publish, arguments["graph"])
            elif name == "graph_index" and db.source and not arguments:
                result = db.start_index()
            elif name == "graph_status" and not arguments:
                result = await asyncio.to_thread(db.status)
            else:
                result = await asyncio.to_thread(db.read, name, **arguments)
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
    commands.add_parser("index")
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
            print(json.dumps(HydraDB().index()))
        else:
            import uvicorn

            uvicorn.run(build_app(args.host, args.port), host=args.host, port=args.port)
    except ImportError:
        parser.error('Serving requires pip install ".[mcp]"')
    except (ValueError, RuntimeError, OSError) as exc:
        parser.error(str(exc))
