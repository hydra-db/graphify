"""Keep the HydraDB graphs of the repos under one Git URL prefix up to date."""

import base64
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from graphify.hydradb import HydraDB

_NAME = re.compile(r"(?!\.{1,2}$)[\w.-]{1,100}", re.ASCII)
_HOUR = 3600
_ATTEMPTS = 2


def _now():
    return datetime.now(timezone.utc)


def _indexing(db):
    return (db.status() or {}).get("indexing")


class Indexer:
    """Indexes one repo at a time, and repeats that daily for the ones that changed.

    The database holds the list, so a restarted server continues with it.
    """

    def __init__(self, prefix):
        url = urlsplit(prefix)
        if not url.scheme or not prefix.endswith("/") or url.username or url.password:
            raise ValueError(
                "GIT_URL_PREFIX must end with / and hold no credentials, like https://github.com/my-org/"
            )
        self.prefix = prefix
        # A container restarts with the same process ID, so this also finds what a killed server
        # left. Not tempfile.gettempdir(): it picks another directory when this one is full.
        root = os.getenv("TMPDIR") or "/tmp"
        self._scratch = os.path.join(root, f"graphify-index-{os.getpid()}")
        self._queue = queue.Queue()
        self._pending = set()
        self._lock = threading.Lock()

    def start(self):
        for loop in (self._index_queued, self._resume_hourly):
            threading.Thread(target=loop, daemon=True).start()

    def add(self, names):
        if not isinstance(names, list) or not 1 <= len(names) <= 50:
            raise ValueError("Expected a list of 1 to 50 repos")
        if not all(isinstance(name, str) and _NAME.fullmatch(name) for name in names):
            raise ValueError('Repo names have no owner, like ["api", "web"]')
        repos = [name.lower() for name in names]
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(self._head, repos))
        for repo in repos:
            self._enqueue(repo, self._mark_queued)

    def resume(self):
        for row in HydraDB("repos").repos():
            repo, indexing = row["repo"], row["indexing"]
            if indexing and self._due(repo, indexing):
                # An index may have finished since the list was read.
                try:
                    self._enqueue(repo, lambda repo: _indexing(HydraDB(repo)) == indexing)
                except RuntimeError as exc:
                    print(f"Cannot queue {repo}: {exc}", file=sys.stderr, flush=True)

    def _due(self, repo, indexing):
        if indexing["state"] in ("queued", "running"):
            return True
        if _now() - datetime.fromisoformat(indexing["finished_at"]) < timedelta(days=1):
            return False
        if indexing["state"] == "failed" and indexing.get("attempts", 0) <= _ATTEMPTS:
            return True
        try:
            return self._head(repo) != indexing.get("commit")
        except RuntimeError:
            # A repo that became unreadable is queued too, so that graph_status shows why.
            return indexing["state"] == "done"

    def _resume_hourly(self):
        while True:
            try:
                self.resume()
            except Exception as exc:
                print(f"Cannot read the list of repos: {exc}", file=sys.stderr, flush=True)
            time.sleep(_HOUR)

    def _mark_queued(self, repo):
        HydraDB(repo).track(state="queued", error=None)
        return True

    def _enqueue(self, repo, prepare):
        # The lock covers the database call, so that concurrent calls cannot queue a repo twice.
        with self._lock:
            if repo not in self._pending and prepare(repo):
                self._pending.add(repo)
                self._queue.put(repo)

    def _index_queued(self):
        while True:
            repo = self._queue.get()
            self._index(repo)
            with self._lock:
                self._pending.discard(repo)

    def _index(self, repo):
        started = _now().isoformat(timespec="seconds")
        work = self._scratch
        attempts = 1
        try:
            db = HydraDB(repo)
            last = _indexing(db) or {}
            if last.get("state") == "running":
                attempts += last.get("attempts", 0)
            # Running out of memory kills the server too. Without a limit it would restart
            # into the same index forever.
            if attempts > _ATTEMPTS:
                raise RuntimeError(
                    "The server stopped twice during this index. It may need more memory"
                )
            db.track(
                state="running",
                commit=self._head(repo),
                started_at=started,
                finished_at=None,
                error=None,
                attempts=attempts,
            )
            shutil.rmtree(work, ignore_errors=True)
            os.mkdir(work, 0o700)
            source = os.path.join(work, repo)
            self._git("clone", "--quiet", "--depth=1", self.prefix + repo, source)
            commit = self._git("-C", source, "rev-parse", "HEAD")
            db.index(source, work)
            outcome = {"state": "done", "commit": commit}
        except Exception as exc:
            print(f"Index of {repo} failed: {exc}", file=sys.stderr, flush=True)
            outcome = {"state": "failed", "error": str(exc), "attempts": attempts}
        finally:
            shutil.rmtree(work, ignore_errors=True)
        try:
            HydraDB(repo).track(**outcome, finished_at=_now().isoformat(timespec="seconds"))
        except Exception as exc:
            print(f"Cannot save the state of {repo}: {exc}", file=sys.stderr, flush=True)

    def _head(self, repo):
        try:
            return self._git("ls-remote", self.prefix + repo, "HEAD").split("\t")[0]
        except RuntimeError as exc:
            raise RuntimeError(f"Cannot read {self.prefix}{repo}: {exc}") from exc

    def _git(self, *args):
        env = {
            "PATH": os.getenv("PATH", os.defpath),
            "HOME": self._scratch,
            "GIT_TERMINAL_PROMPT": "0",
        }
        if token := os.getenv("GIT_TOKEN"):
            # The environment keeps the token off the command line and out of the checkout.
            basic = base64.b64encode(f"x-access-token:{token}".encode()).decode()
            env |= {
                "GIT_CONFIG_COUNT": "1",
                "GIT_CONFIG_KEY_0": f"http.{self.prefix}.extraHeader",
                "GIT_CONFIG_VALUE_0": f"Authorization: Basic {basic}",
            }
        try:
            done = subprocess.run(
                ["git", *args], env=env, check=True, capture_output=True, text=True, timeout=900
            )
        except (subprocess.SubprocessError, OSError) as exc:
            detail = getattr(exc, "stderr", None) or str(exc)
            raise RuntimeError(f"git {args[0]} failed: {str(detail).strip()[-500:]}") from exc
        return done.stdout.strip()
