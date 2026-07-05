"""Local process supervisor: launch API + relay + workers with one command.

Runs each component as its own child process (same isolation as the systemd
units in infra/), prefixes their log output, restarts any that crash, and
shuts them all down together on Ctrl+C.

Usage:
    uv run python run_local.py                 # start everything
    uv run python run_local.py api relay        # start only a subset
    uv run python run_local.py api relay worker:push

This is a dev convenience only. In production these run as separate systemd
services (see infra/systemd/), not under this supervisor.
"""
from __future__ import annotations

import signal
import subprocess
import sys
import threading
import time

PY = sys.executable  # the venv python we're already running under

# name -> command. Kept as separate OS processes on purpose (Goal A).
PROCS: dict[str, list[str]] = {
    "api":          [PY, "-m", "uvicorn", "app.api.main:app", "--port", "8011"],
    "relay":        [PY, "-m", "app.relay"],
    "worker:email": [PY, "-m", "app.worker", "email"],
    "worker:sms":   [PY, "-m", "app.worker", "sms"],
    "worker:push":  [PY, "-m", "app.worker", "push"],
    # DLQ consumers are optional locally; uncomment to run them too.
    # "dlq:email":  [PY, "-m", "app.dlq", "email"],
    # "dlq:sms":    [PY, "-m", "app.dlq", "sms"],
    # "dlq:push":   [PY, "-m", "app.dlq", "push"],
}

RESTART_BACKOFF_S = 2.0

_stopping = threading.Event()
_children: dict[str, subprocess.Popen] = {}
_lock = threading.Lock()


def _spawn(name: str, cmd: list[str]) -> subprocess.Popen:
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    threading.Thread(target=_pump, args=(name, proc), daemon=True).start()
    return proc


def _pump(name: str, proc: subprocess.Popen) -> None:
    """Prefix every line of a child's output with its name."""
    assert proc.stdout is not None
    for line in proc.stdout:
        print(f"[{name}] {line.rstrip()}", flush=True)


def _supervise(names: list[str]) -> None:
    for name in names:
        with _lock:
            _children[name] = _spawn(name, PROCS[name])
        print(f"[supervisor] started {name}", flush=True)

    while not _stopping.is_set():
        time.sleep(0.5)
        if _stopping.is_set():
            break
        for name in names:
            with _lock:
                proc = _children.get(name)
            if proc is None:
                continue
            code = proc.poll()
            if code is not None and not _stopping.is_set():
                print(f"[supervisor] {name} exited (code {code}); "
                      f"restarting in {RESTART_BACKOFF_S}s", flush=True)
                time.sleep(RESTART_BACKOFF_S)
                if _stopping.is_set():
                    break
                with _lock:
                    _children[name] = _spawn(name, PROCS[name])
                print(f"[supervisor] restarted {name}", flush=True)


def _shutdown(*_: object) -> None:
    if _stopping.is_set():
        return
    _stopping.set()
    print("\n[supervisor] shutting down; terminating children...", flush=True)
    with _lock:
        procs = list(_children.items())
    for name, proc in procs:
        if proc.poll() is None:
            proc.terminate()
    deadline = time.time() + 10
    for name, proc in procs:
        remaining = max(0.0, deadline - time.time())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            print(f"[supervisor] {name} did not stop; killing", flush=True)
            proc.kill()
    print("[supervisor] all children stopped", flush=True)


def main() -> None:
    requested = sys.argv[1:] or list(PROCS)
    unknown = [n for n in requested if n not in PROCS]
    if unknown:
        print(f"unknown process names: {unknown}", flush=True)
        print(f"available: {list(PROCS)}", flush=True)
        sys.exit(2)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    print(f"[supervisor] launching: {requested}", flush=True)
    try:
        _supervise(requested)
    finally:
        _shutdown()


if __name__ == "__main__":
    main()
