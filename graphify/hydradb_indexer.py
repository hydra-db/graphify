"""Keep the HydraDB graphs of the repos under one Git URL prefix up to date."""

import base64
import os
import queue
import re
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from graphify.hydradb import HydraDB

_NAME = re.compile(r"(?!\.{1,2}$)[\w.-]{1,100}", re.ASCII)
_HOUR = 3600


def _now():
    return datetime.now(timezone.utc)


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
            if repo not in self._pending:
                HydraDB(repo).track(state="queued", attempts=0, error=None)
                self._enqueue(repo)

    def resume(self):
        for row in HydraDB("repos").repos():
            indexing = row["indexing"]
            if not indexing:
                continue
            if indexing["state"] in ("done", "failed"):
                if _now() - datetime.fromisoformat(indexing["finished_at"]) < timedelta(days=1):
                    continue
                try:
                    if self._head(row["repo"]) == indexing.get("commit"):
                        continue
                except RuntimeError:
                    pass  # Queued too, so that graph_status shows why it cannot be read.
            self._enqueue(row["repo"])

    def _resume_hourly(self):
        while True:
            try:
                self.resume()
            except Exception as exc:
                print(f"Cannot read the list of repos: {exc}", file=sys.stderr, flush=True)
            time.sleep(_HOUR)

    def _enqueue(self, repo):
        with self._lock:
            if repo not in self._pending:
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
        try:
            db = HydraDB(repo)
            attempts = ((db.status() or {}).get("indexing") or {}).get("attempts", 0) + 1
            # Running out of memory kills the server too. Without a limit it would restart
            # into the same index forever.
            if attempts > 2:
                raise RuntimeError(
                    "The server stopped twice during this index. It may need more memory"
                )
            db.track(
                state="running", started_at=started, finished_at=None, error=None, attempts=attempts
            )
            with tempfile.TemporaryDirectory() as work:
                source = os.path.join(work, repo)
                self._git("clone", "--quiet", "--depth=1", self.prefix + repo, source)
                commit = self._git("-C", source, "rev-parse", "HEAD")
                db.index(source)
            outcome = {"state": "done", "commit": commit}
        except Exception as exc:
            print(f"Index of {repo} failed: {exc}", file=sys.stderr, flush=True)
            outcome = {"state": "failed", "error": str(exc)}
        try:
            finished = _now().isoformat(timespec="seconds")
            HydraDB(repo).track(**outcome, finished_at=finished, attempts=0)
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
            "HOME": tempfile.gettempdir(),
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
