import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import uuid4

import pytest

from graphify.hydradb import HydraDB, build_app, main
from graphify.hydradb_indexer import Indexer


GRAPH = {
    "nodes": [{"id": "a", "label": "Alice's function"}, {"id": "b", "label": "Beta"}],
    "links": [{"source": "a", "target": "b", "relation": "calls", "confidence": "EXTRACTED"}],
}


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.delenv("GIT_URL_PREFIX", raising=False)
    monkeypatch.delenv("GIT_TOKEN", raising=False)
    monkeypatch.setenv("HYDRADB_URL", "https://example.org/api")
    monkeypatch.setenv("HYDRADB_TOKEN", "database-test-key")
    monkeypatch.setenv("HYDRADB_GRAPH", "demo")
    monkeypatch.setenv("HYDRADB_NAMESPACE", "team/{repo}")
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
    response.read.return_value = b'{"columns": ["nodes"], "rows": [[{"type": "integer", "value": 0}]]}'
    main(["publish", str(path)])
    assert json.loads(capsys.readouterr().out) == {"repo": "example", "nodes": 2, "links": 1}
    first, second, *_, saved = conn.request.call_args_list
    method, endpoint, body, headers = first.args
    assert (method, endpoint) == ("POST", "/api/v1/graphs/demo/query")
    assert headers["Authorization"] == "Bearer database-test-key"
    assert headers["X-Graph-Namespace"] == "team/ZXhhbXBsZQ"
    assert saved.args[3]["X-Graph-Namespace"] == "team/cmVwb3M"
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
    conn.request.reset_mock()
    assert HydraDB().read("search_nodes", term="alice", limit=3) == [{"node": GRAPH["nodes"][0]}] * 3
    parts = [json.loads(call.args[2])["parameters"]["part"] for call in conn.request.call_args_list]
    assert sorted(parts) == [f"example:{part}" for part in range(8)]
    response.status = 403
    response.read.return_value = b'{"error": {"code": "forbidden", "message": "no access"}}'
    with pytest.raises(RuntimeError, match="403.*forbidden"):
        HydraDB().publish(GRAPH)


def _written(query):
    rows = [call.kwargs["rows"] for call in query.call_args_list if "rows" in call.kwargs]
    return [batch for batch in rows if "part" in batch[0]]


def test_batches_and_validation(configured, monkeypatch):
    db = HydraDB()
    db._query = Mock(return_value=[{"nodes": 0}])
    with pytest.raises(ValueError, match="endpoint"):
        db.publish({"nodes": [], "links": GRAPH["links"]})
    with pytest.raises(ValueError, match="limit"):
        db.read("neighbors", node_id="a", limit=101)
    db._query.assert_not_called()
    db.publish({"nodes": [{"id": i} for i in range(251)]})
    first, second = _written(db._query)
    assert (len(first), len(second)) == (250, 1)
    assert first[0]["run"] == second[0]["run"]
    db._query.reset_mock()
    db.publish({"nodes": [{"id": i, "doc": "x" * 300_000} for i in range(3)]})
    assert [len(rows) for rows in _written(db._query)] == [1, 1, 1]
    monkeypatch.setenv("HYDRADB_TOKEN", "  ")
    with pytest.raises(ValueError, match="HYDRADB_TOKEN"):
        HydraDB()


def test_repeats_a_write_the_database_could_not_answer(configured, monkeypatch):
    monkeypatch.setattr("graphify.hydradb.time.sleep", Mock())
    db = HydraDB()
    failures = [RuntimeError("HydraDB query failed (HTTP 503): x"), RuntimeError("unavailable")]
    db._query = Mock(side_effect=[*failures, *[[{"nodes": 0}]] * 20])
    db.publish(GRAPH)
    first, *again = _written(db._query)
    assert again == [first, first]
    db._query = Mock(side_effect=RuntimeError("HydraDB query failed (HTTP 403): forbidden"))
    with pytest.raises(RuntimeError, match="403"):
        db.publish(GRAPH)
    db._query.assert_called_once()


def test_cli_index(configured, monkeypatch, tmp_path, capsys):
    query = Mock(return_value=[{"removed": 0, "nodes": 0, "indexing": None}])
    monkeypatch.setattr(HydraDB, "_query", query)
    with pytest.raises(RuntimeError, match="(?s)extraction failed: .*No code files"):
        HydraDB().index(tmp_path)
    assert not _written(query)
    (tmp_path / "demo.py").write_text("def greet():\n    return 42\n")
    main(["index", str(tmp_path)])
    assert json.loads(capsys.readouterr().out)["nodes"] >= 2
    assert not (tmp_path / "graphify-out").exists()
    assert any("greet" in row["name"] for rows in _written(query) for row in rows)


def test_index_limits_workers_and_checks_database_first(configured, monkeypatch, tmp_path):
    monkeypatch.setenv("GRAPHIFY_MAX_WORKERS", "3")
    monkeypatch.setenv("GIT_TOKEN", "git-test-key")
    run = Mock(side_effect=OSError("stop here"))
    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr(HydraDB, "_query", Mock(side_effect=RuntimeError("HTTP 403")))
    with pytest.raises(RuntimeError, match="403"):
        HydraDB().index(tmp_path)
    run.assert_not_called()
    monkeypatch.setattr(HydraDB, "_query", Mock(return_value=[]))
    with pytest.raises(RuntimeError, match="stop here"):
        HydraDB().index(tmp_path)
    env = run.call_args.kwargs["env"]
    assert env["GRAPHIFY_MAX_WORKERS"] == "3"
    assert not {"HYDRADB_TOKEN", "MCP_TOKEN", "GIT_TOKEN"} & set(env)


def test_index_keeps_the_graph_from_other_writers_and_empty_results(
    configured, monkeypatch, tmp_path
):
    db = HydraDB()
    db._query = Mock(return_value=[])

    def publish_meanwhile(source, scratch):
        with pytest.raises(RuntimeError, match="Another index or publish of this repo is running"):
            HydraDB("example").publish(GRAPH)
        return {"nodes": []}

    monkeypatch.setattr(db, "_extract", publish_meanwhile)
    with pytest.raises(ValueError, match="empty"):
        db.index(tmp_path)
    assert not any(call.kwargs.keys() & {"rows", "run"} for call in db._query.call_args_list)


class GitHost:
    def __init__(self, root):
        self.root = root
        self.prefix = root.as_uri() + "/"

    def commit(self, repo, source):
        path = self.root / repo
        path.mkdir(exist_ok=True)
        (path / "demo.py").write_text(source)
        git = ["git", "-C", str(path), "-c", "user.name=t", "-c", "user.email=t@t"]
        for step in (["init", "-q"], ["add", "."], ["commit", "-qm", "demo"]):
            subprocess.run([*git, *step], check=True)
        return subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()


@pytest.fixture
def git_host(monkeypatch, tmp_path):
    host = GitHost(tmp_path)
    monkeypatch.setenv("GIT_URL_PREFIX", host.prefix)
    return host


@pytest.fixture
def registry(configured, monkeypatch):
    """Replaces the database rows that hold the state of each repo."""
    states, history = {}, []

    def row(repo):
        return {"repo": repo, "nodes": 1, "indexing": states.get(repo)}

    def track(self, **change):
        states[self.repo] = {**(states.get(self.repo) or {}), **change}
        history.append(f"{self.repo} {change['state']}")

    monkeypatch.setattr(HydraDB, "repos", lambda self: [row(repo) for repo in list(states)])
    monkeypatch.setattr(HydraDB, "status", lambda self: row(self.repo))
    monkeypatch.setattr(HydraDB, "track", track)
    monkeypatch.setattr(HydraDB, "index", Mock(side_effect=RuntimeError("stop here")))
    return states, history


def _wait_for(states, repo, state):
    deadline = time.time() + 20
    while states[repo]["state"] != state:
        assert time.time() < deadline, states
        time.sleep(0.05)


def test_indexer_runs_one_repo_at_a_time(git_host, registry):
    states, history = registry
    git_host.commit("one", "")
    git_host.commit("two", "")
    indexer = Indexer(git_host.prefix)
    with pytest.raises(RuntimeError, match="Cannot read .*/missing"):
        indexer.add(["one", "missing"])
    for names in (["../other"], [".."], ["org/repo"], [], "one", [1]):
        with pytest.raises(ValueError):
            indexer.add(names)
    assert not history
    indexer.start()
    indexer.add(["One", "two"])
    _wait_for(states, "two", "failed")
    assert [step for step in history if "queued" not in step] == [
        "one running",
        "one failed",
        "two running",
        "two failed",
    ]
    assert states["one"]["error"] == "stop here"


def test_indexer_continues_after_a_restart_and_repeats_what_is_due(git_host, registry):
    states, history = registry
    now = datetime.now(timezone.utc)
    old = (now - timedelta(days=1, seconds=1)).isoformat()
    names = ("cut", "fatal", "same", "fresh", "flaky", "too-big", "fixed", "moved")
    head = {name: git_host.commit(name, "") for name in names}
    states |= {
        "cut": {"state": "running", "attempts": 1},
        "fatal": {"state": "running", "attempts": 2},
        "same": {"state": "done", "commit": head["same"], "finished_at": old, "attempts": 2},
        "fresh": {"state": "done", "commit": "older", "finished_at": now.isoformat()},
        "flaky": {"state": "failed", "commit": head["flaky"], "finished_at": old, "attempts": 2},
        "too-big": {"state": "failed", "commit": head["too-big"], "finished_at": old, "attempts": 3},
        "unreadable": {"state": "failed", "commit": "any", "finished_at": old, "attempts": 3},
        "fixed": {"state": "failed", "commit": "older", "finished_at": old, "attempts": 3},
        "moved": {"state": "done", "commit": "older", "finished_at": old},
        "published": None,
    }
    Indexer(git_host.prefix).start()
    _wait_for(states, "moved", "failed")
    assert history == ["cut running", "cut failed", "fatal failed"] + [
        f"{name} {state}" for name in ("flaky", "fixed", "moved") for state in ("running", "failed")
    ]
    assert states["fatal"]["attempts"] == 3 and "more memory" in states["fatal"]["error"]
    assert (states["fixed"]["attempts"], states["fixed"]["commit"]) == (1, head["fixed"])


def test_indexer_does_not_repeat_an_index_that_finished_meanwhile(git_host, registry, monkeypatch):
    states, history = registry
    git_host.commit("one", "")
    states["one"] = {"state": "done", "finished_at": datetime.now(timezone.utc).isoformat()}
    stale = [{"repo": "one", "nodes": 1, "indexing": {"state": "running", "attempts": 1}}]
    monkeypatch.setattr(HydraDB, "repos", lambda self: stale)
    indexer = Indexer(git_host.prefix)
    indexer.resume()
    assert indexer._queue.empty()
    indexer.add(["one"])
    assert history == ["one queued"]


def test_indexer_queues_a_repo_once(git_host, registry, monkeypatch):
    _, history = registry
    git_host.commit("one", "")
    indexer = Indexer(git_host.prefix)
    track = HydraDB.track
    failures = [RuntimeError("HTTP 503")]

    def slow_track(self, **change):
        time.sleep(0.2)
        if failures:
            raise failures.pop()
        track(self, **change)

    monkeypatch.setattr(HydraDB, "track", slow_track)
    with ThreadPoolExecutor(3) as pool:
        calls = [pool.submit(indexer.add, names) for names in (["one"], ["one", "one"], ["one"])]
    assert [str(call.exception()) for call in calls if call.exception()] == ["HTTP 503"]
    assert history == ["one queued"]
    assert indexer._queue.qsize() == 1


def test_indexer_continues_when_the_state_of_one_repo_cannot_be_read(registry, monkeypatch):
    states, _ = registry
    states |= {"one": {"state": "queued"}, "two": {"state": "queued"}}
    status = Mock(side_effect=[RuntimeError("HTTP 503"), {"indexing": states["two"]}])
    monkeypatch.setattr(HydraDB, "status", status)
    indexer = Indexer("https://example.org/org/")
    indexer.resume()
    assert indexer._queue.get_nowait() == "two"
    assert indexer._queue.empty()


def test_indexer_removes_what_a_killed_server_left(git_host, registry, monkeypatch, tmp_path):
    states, _ = registry
    git_host.commit("one", "")
    scratch = tmp_path / "scratch"
    monkeypatch.setenv("TMPDIR", str(scratch))
    left = scratch / f"graphify-index-{os.getpid()}"
    (left / "one" / ".git").mkdir(parents=True)
    indexer = Indexer(git_host.prefix)
    indexer.start()
    indexer.add(["one"])
    _wait_for(states, "one", "failed")
    assert states["one"]["error"] == "stop here"
    assert not left.exists()


def test_indexer_rejects_unsafe_prefixes():
    for prefix in ("https://github.com/org", "https://token@github.com/org/", "org/"):
        with pytest.raises(ValueError, match="GIT_URL_PREFIX"):
            Indexer(prefix)


def _index_and_wait(call, *repos):
    call("graph_index", repos=list(repos))
    deadline = time.time() + 120
    while True:
        rows = {row["repo"]: row for row in call("graph_status")}
        if all(rows[repo]["indexing"]["state"] == "done" for repo in repos):
            return [rows[repo] for repo in repos]
        assert not any(rows[repo]["indexing"]["state"] == "failed" for repo in repos), rows
        assert time.time() < deadline, rows
        time.sleep(0.2)


def _exercise_mcp(repo, commit=None):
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
        if commit:
            expected.add("graph_index")
        assert {t["name"] for t in rpc("tools/list")["tools"]} == expected
        if commit:
            assert rpc("tools/call", name="graph_index", arguments={"repos": ["/"]})["isError"]
            commit(repo, "def greet():\n    return 42\n")
            commit(f"{repo}-2", "def elsewhere():\n    return 1\n")
            [first, _] = _index_and_wait(call, repo, f"{repo}-2")
            assert first["nodes"] >= 2
            assert call("search_nodes", repo=repo, term="greet")[0]["node"]["source_file"] == "demo.py"
            assert call("search_nodes", repo=repo, term="elsewhere") == []
            commit(repo, "def hello():\n    return 42\n")
            assert _index_and_wait(call, repo)[0]["indexing"]["commit"] != first["indexing"]["commit"]
            assert call("search_nodes", repo=repo, term="greet") == []
            assert call("search_nodes", repo=repo, term="hello")
            assert call("search_nodes", repo=f"{repo}-2", term="elsewhere")
        for _ in range(2):
            assert call("publish_graph", repo=repo, graph=GRAPH)["links"] == 1
        assert call("search_nodes", repo=repo, term="ALICE") == [{"node": GRAPH["nodes"][0]}]
        assert call("neighbors", repo=repo, node_id="b") == [
            {"source": GRAPH["nodes"][0], "edge": GRAPH["links"][0], "target": GRAPH["nodes"][1]}
        ]


def test_http_mcp(configured, monkeypatch):
    pytest.importorskip("mcp")
    monkeypatch.setenv("MCP_TOKEN", "")
    with pytest.raises(ValueError, match="MCP_TOKEN"):
        build_app("127.0.0.1", 8080)
    monkeypatch.setenv("MCP_TOKEN", "mcp-test-key")
    node, edge = json.dumps(GRAPH["nodes"][0]), json.dumps(GRAPH["links"][0])
    target = json.dumps(GRAPH["nodes"][1])

    def answer(self, query, namespace=None, **parameters):
        if "term" in parameters:
            return [{"node": node}] if parameters["part"].endswith(":3") else []
        if "<-[r:GRAPHIFY]-" in query:
            return [{"source": node, "edge": edge, "target": target}]
        return [{"nodes": 0}] if "count(n)" in query else []

    query = Mock(side_effect=answer)
    monkeypatch.setattr(HydraDB, "_query", lambda *args, **kwargs: query(*args, **kwargs))
    _exercise_mcp("example")
    first, again = (
        [{key: value for key, value in row.items() if key != "run"} for row in rows]
        for rows in _written(query)
    )
    assert first == again


@pytest.mark.skipif(os.getenv("GRAPHIFY_TEST_HYDRADB") != "1", reason="writes to a live test graph")
def test_live_http_mcp(git_host, monkeypatch):
    monkeypatch.setenv("MCP_TOKEN", "mcp-test-key")
    _exercise_mcp(f"demo-{uuid4()}", git_host.commit)
