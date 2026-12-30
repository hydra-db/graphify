import json
import os
import time
from unittest.mock import Mock
from uuid import uuid4

import pytest

from graphify.hydradb import HydraDB, build_app, main


GRAPH = {
    "nodes": [{"id": "a", "label": "Alice's function"}, {"id": "b", "label": "Beta"}],
    "links": [{"source": "a", "target": "b", "relation": "calls", "confidence": "EXTRACTED"}],
}


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.delenv("HYDRADB_SOURCE", raising=False)
    monkeypatch.setenv("HYDRADB_URL", "https://example.org/api")
    monkeypatch.setenv("HYDRADB_TOKEN", "database-test-key")
    monkeypatch.setenv("HYDRADB_GRAPH", "demo")
    monkeypatch.setenv("HYDRADB_NAMESPACE", "team")
    monkeypatch.setenv("HYDRADB_CELL", "cell-1")
    monkeypatch.setenv("GRAPHIFY_PROJECT", "example")
    monkeypatch.setenv("MCP_TOKEN", "mcp-test-key")


def test_cli_http_contract(configured, monkeypatch, tmp_path, capsys):
    path = tmp_path / "graph.json"
    path.write_text(json.dumps(GRAPH))
    conn = Mock()
    monkeypatch.setattr("http.client.HTTPSConnection", Mock(return_value=conn))
    response = conn.getresponse.return_value
    response.status = 200
    response.read.return_value = b'{"columns": [], "rows": []}'
    main(["publish", str(path)])
    assert json.loads(capsys.readouterr().out) == {"project": "example", "nodes": 2, "links": 1}
    first, second = conn.request.call_args_list
    method, endpoint, body, headers = first.args
    assert (method, endpoint) == ("POST", "/api/v1/graphs/demo/query")
    assert headers["Authorization"] == "Bearer database-test-key"
    assert headers["X-Graph-Namespace"] == "team"
    payload = json.loads(body)
    assert payload["cell_id"] == "cell-1"
    assert "Alice" not in payload["query"]
    a, b = payload["parameters"]["rows"]
    assert json.loads(a["data"]) == GRAPH["nodes"][0]
    assert 0 <= a["vertex"] < 2**63
    edge = json.loads(second.args[2])["parameters"]["rows"][0]
    assert (edge["src"], edge["dst"]) == (a["vertex"], b["vertex"])
    response.read.return_value = json.dumps(
        {"columns": ["node"], "rows": [[{"type": "string", "value": a["data"]}]]}
    ).encode()
    assert HydraDB().read("search_nodes", term="alice") == [{"node": GRAPH["nodes"][0]}]
    response.status = 403
    response.read.return_value = b'{"error": {"code": "forbidden", "message": "no access"}}'
    with pytest.raises(RuntimeError, match="403.*forbidden"):
        HydraDB().publish(GRAPH)


def test_batches_and_validation(configured, monkeypatch):
    db = HydraDB()
    db._query = Mock()
    with pytest.raises(ValueError, match="endpoint"):
        db.publish({"nodes": [], "links": GRAPH["links"]})
    with pytest.raises(ValueError, match="limit"):
        db.read("neighbors", node_id="a", limit=101)
    db._query.assert_not_called()
    db.publish({"nodes": [{"id": i} for i in range(251)]})
    first, second = [call.kwargs["rows"] for call in db._query.call_args_list]
    assert (len(first), len(second)) == (250, 1)
    assert first[0]["run"] == second[0]["run"]
    db._query.reset_mock()
    db.publish({"nodes": [{"id": i, "doc": "x" * 300_000} for i in range(3)]})
    assert [len(call.kwargs["rows"]) for call in db._query.call_args_list] == [1, 1, 1]
    monkeypatch.setenv("HYDRADB_TOKEN", "  ")
    with pytest.raises(ValueError, match="HYDRADB_TOKEN"):
        HydraDB()


def test_cli_index(configured, monkeypatch, tmp_path, capsys):
    with pytest.raises(ValueError, match="HYDRADB_SOURCE"):
        HydraDB().index()
    monkeypatch.setenv("HYDRADB_SOURCE", str(tmp_path))
    query = Mock(return_value=[{"removed": 0}])
    monkeypatch.setattr(HydraDB, "_query", query)
    with pytest.raises(RuntimeError, match="(?s)extraction failed: .*No code files"):
        HydraDB().index()
    assert not any("rows" in call.kwargs for call in query.call_args_list)
    (tmp_path / "demo.py").write_text("def greet():\n    return 42\n")
    main(["index"])
    assert json.loads(capsys.readouterr().out)["nodes"] >= 2
    assert not (tmp_path / "graphify-out").exists()
    written = [row for call in query.call_args_list for row in call.kwargs.get("rows", [])]
    assert any("greet" in row.get("name", "") for row in written)


def test_index_limits_workers_and_checks_database_first(configured, monkeypatch, tmp_path):
    monkeypatch.setenv("HYDRADB_SOURCE", str(tmp_path))
    monkeypatch.setenv("GRAPHIFY_MAX_WORKERS", "3")
    run = Mock(side_effect=OSError("stop here"))
    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr(HydraDB, "_query", Mock(side_effect=RuntimeError("HTTP 403")))
    with pytest.raises(RuntimeError, match="403"):
        HydraDB().index()
    run.assert_not_called()
    monkeypatch.setattr(HydraDB, "_query", Mock())
    with pytest.raises(RuntimeError, match="stop here"):
        HydraDB().index()
    env = run.call_args.kwargs["env"]
    assert env["GRAPHIFY_MAX_WORKERS"] == "3"
    assert not {"HYDRADB_TOKEN", "MCP_TOKEN"} & set(env)


def test_index_keeps_the_graph_from_other_writers_and_empty_results(
    configured, monkeypatch, tmp_path
):
    monkeypatch.setenv("HYDRADB_SOURCE", str(tmp_path))
    db = HydraDB()
    db._query = Mock()

    def publish_meanwhile():
        with pytest.raises(RuntimeError, match="Another index or publish is running"):
            db.publish(GRAPH)
        return {"nodes": []}

    monkeypatch.setattr(db, "_extract", publish_meanwhile)
    with pytest.raises(ValueError, match="empty"):
        db.index()
    assert not any(call.kwargs.keys() & {"rows", "run"} for call in db._query.call_args_list)


def test_background_index_reports_failure(configured, monkeypatch, tmp_path):
    monkeypatch.setenv("HYDRADB_SOURCE", str(tmp_path))
    monkeypatch.setattr(HydraDB, "_query", Mock(return_value=[{"nodes": 0}]))
    db = HydraDB()
    assert db.status()["indexing"] is None
    assert db.start_index()["indexing"]["state"] == "running"
    while db.status()["indexing"]["state"] == "running":
        time.sleep(0.1)
    indexing = db.status()["indexing"]
    assert indexing["state"] == "failed"
    assert "extraction failed" in indexing["error"]


def _index_and_wait(call):
    assert call("graph_index")["indexing"]["state"] == "running"
    while (status := call("graph_status"))["indexing"]["state"] == "running":
        time.sleep(0.2)
    assert status["indexing"]["state"] == "done", status
    assert status["nodes"] == status["indexing"]["nodes"] >= 2


def _exercise_mcp(index=None):
    pytest.importorskip("mcp")
    from starlette.testclient import TestClient

    with TestClient(build_app("127.0.0.1", 8080), base_url="http://127.0.0.1") as client:
        assert client.post("/mcp").status_code == 401
        client.headers.update(
            {
                "Authorization": "Bearer mcp-test-key",
                "Accept": "application/json, text/event-stream",
            }
        )

        def rpc(method, **params):
            response = client.post(
                "/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
            )
            return response.json()["result"]

        def call(name, **arguments):
            result = rpc("tools/call", name=name, arguments=arguments)
            assert not result["isError"], result
            return json.loads(result["content"][0]["text"])

        expected = {"publish_graph", "neighbors", "search_nodes", "graph_status"}
        if index:
            expected.add("graph_index")
        assert {t["name"] for t in rpc("tools/list")["tools"]} == expected
        if index:
            assert rpc("tools/call", name="graph_index", arguments={"path": "/"})["isError"]
            _index_and_wait(call)
            assert call("search_nodes", term="greet")[0]["node"]["source_file"] == "demo.py"
            index.write_text("def hello():\n    return 42\n")
            _index_and_wait(call)
            assert call("search_nodes", term="greet") == []
            assert call("search_nodes", term="hello")
        for _ in range(2):
            assert call("publish_graph", graph=GRAPH)["links"] == 1
        assert call("search_nodes", term="ALICE") == [{"node": GRAPH["nodes"][0]}]
        assert call("neighbors", node_id="b") == [
            {"source": GRAPH["nodes"][0], "edge": GRAPH["links"][0], "target": GRAPH["nodes"][1]}
        ]


def test_http_mcp(configured, monkeypatch):
    pytest.importorskip("mcp")
    monkeypatch.setenv("MCP_TOKEN", "")
    with pytest.raises(ValueError, match="MCP_TOKEN"):
        build_app("127.0.0.1", 8080)
    monkeypatch.setenv("MCP_TOKEN", "mcp-test-key")
    query = Mock(
        side_effect=[
            [],
            [],
            [],
            [],
            [{"node": json.dumps(GRAPH["nodes"][0])}],
            [],
            [
                {
                    "source": json.dumps(GRAPH["nodes"][0]),
                    "edge": json.dumps(GRAPH["links"][0]),
                    "target": json.dumps(GRAPH["nodes"][1]),
                }
            ],
        ]
    )
    monkeypatch.setattr(HydraDB, "_query", query)
    _exercise_mcp()
    first, again = (
        [
            [
                {key: value for key, value in row.items() if key != "run"}
                for row in call.kwargs["rows"]
            ]
            for call in calls
        ]
        for calls in (query.call_args_list[:2], query.call_args_list[2:4])
    )
    assert first == again


@pytest.mark.skipif(os.getenv("GRAPHIFY_TEST_HYDRADB") != "1", reason="writes to a live test graph")
def test_live_http_mcp(monkeypatch, tmp_path):
    demo = tmp_path / "demo.py"
    demo.write_text("def greet():\n    return 42\n")
    monkeypatch.setenv("HYDRADB_SOURCE", str(tmp_path))
    monkeypatch.setenv("MCP_TOKEN", "mcp-test-key")
    monkeypatch.setenv("GRAPHIFY_PROJECT", str(uuid4()))
    _exercise_mcp(index=demo)
