import asyncio
import os
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional
from flask import Flask, jsonify, render_template, request

from xbox_api import XboxAPI

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_LIST_FILE = BASE_DIR / "list.txt"
DEFAULT_PROXY_FILE = BASE_DIR / "proxy.txt"
DEFAULT_TARGET_URL = os.getenv("XBOX_CHECK_URL", "https://www.gamertagavailability.com/")

app = Flask(__name__)


class CheckerJobState:
    """Thread-safe controller and status tracker for background gamertag checks."""

    def __init__(self):
        self._lock = threading.Lock()
        self.running: bool = False
        self.stop_requested: bool = False
        self.total: int = 0
        self.checked: int = 0
        self.available: List[Dict[str, Any]] = []
        self.taken: List[Dict[str, Any]] = []
        self.errors: List[Dict[str, Any]] = []
        self.last_result: Optional[Dict[str, Any]] = None
        self.message: str = "Idle"
        self._thread: Optional[threading.Thread] = None

    def reset(self, total: int):
        with self._lock:
            self.running = True
            self.stop_requested = False
            self.total = total
            self.checked = 0
            self.available = []
            self.taken = []
            self.errors = []
            self.last_result = None
            self.message = f"Checking 0/{total} gamertags..."

    def record_result(self, result: Dict[str, Any]):
        with self._lock:
            self.checked += 1
            self.last_result = result
            status = result.get("status", "unknown")
            if status == "available":
                self.available.append(result)
            elif status in ("taken", "reserved"):
                self.taken.append(result)
            else:
                self.errors.append(result)
            if self.running:
                self.message = f"Checking {self.checked}/{self.total} gamertags..."

    def request_stop(self):
        with self._lock:
            if self.running:
                self.stop_requested = True
                self.message = "Stopping..."

    def should_stop(self) -> bool:
        with self._lock:
            return self.stop_requested

    def finish(self, message: str):
        with self._lock:
            self.running = False
            self.stop_requested = False
            self.message = message

    def snapshot(self, api: Optional[XboxAPI] = None) -> Dict[str, Any]:
        with self._lock:
            proxy_stats = {}
            if api is not None:
                proxy_stats = {
                    "active_proxies": len(api.proxy_pool._proxies),
                    "tracked_proxies": len(api.proxy_pool._failures),
                }
            return {
                "running": self.running,
                "stop_requested": self.stop_requested,
                "total": self.total,
                "checked": self.checked,
                "available_count": len(self.available),
                "taken_count": len(self.taken),
                "error_count": len(self.errors),
                "available": list(self.available),
                "taken": list(self.taken),
                "errors": list(self.errors),
                "last_result": self.last_result,
                "message": self.message,
                **proxy_stats,
            }


state = CheckerJobState()
active_api: Optional[XboxAPI] = None


def load_lines(filepath: Path, limit: Optional[int] = None) -> List[str]:
    if not filepath.exists():
        return []
    lines = [
        line.strip()
        for line in filepath.read_text(encoding="utf-8", errors="replace").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    return lines[:limit] if limit is not None else lines


async def _run_async_checker(
    gamertags: List[str],
    proxies: List[str],
    url: str,
    concurrency: int,
    timeout: int,
    max_retries: int,
):
    global active_api
    api = XboxAPI(
        url=url,
        proxies=proxies,
        concurrency=concurrency,
        timeout=timeout,
        max_retries=max_retries,
    )
    active_api = api

    async with api:
        async def handle_one(tag: str):
            try:
                if state.should_stop():
                    return
                res = await api.check_gamertag(tag)
                if not state.should_stop():
                    state.record_result(res)
            except asyncio.CancelledError:
                return

        pending = {asyncio.create_task(handle_one(tag)) for tag in gamertags}
        try:
            while pending:
                if state.should_stop():
                    for task in pending:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    break

                done, pending = await asyncio.wait(
                    pending,
                    timeout=0.25,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    if not task.cancelled():
                        exc = task.exception()
                        if exc:
                            state.record_result({
                                "gamertag": "unknown",
                                "status": "error",
                                "detail": f"{type(exc).__name__}: {exc}",
                            })
        finally:
            if pending:
                for task in pending:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

    if state.should_stop():
        state.finish(f"Stopped at {state.checked}/{state.total}")
    else:
        state.finish(f"Completed ({state.checked}/{state.total} checked)")


def _worker_entry(
    gamertags: List[str],
    proxies: List[str],
    url: str,
    concurrency: int,
    timeout: int,
    max_retries: int,
):
    try:
        asyncio.run(
            _run_async_checker(
                gamertags=gamertags,
                proxies=proxies,
                url=url,
                concurrency=concurrency,
                timeout=timeout,
                max_retries=max_retries,
            )
        )
    except Exception as exc:
        state.finish(f"Error: {exc}")


@app.route("/")
def index():
    return render_template("index.html", default_url=DEFAULT_TARGET_URL)


@app.route("/api/start", methods=["POST"])
def api_start():
    if state.running:
        return jsonify({"ok": False, "error": "A check is already running."}), 409

    payload = request.get_json(silent=True) or {}
    url = (payload.get("url") or DEFAULT_TARGET_URL).strip()
    concurrency = max(1, min(int(payload.get("concurrency", 1)), 10))
    timeout = max(5, min(int(payload.get("timeout", 30)), 120))
    max_retries = max(0, min(int(payload.get("max_retries", 1)), 5))
    proxy_limit = int(payload.get("proxy_limit", 40))

    raw_tags = payload.get("gamertags")
    if isinstance(raw_tags, list) and raw_tags:
        gamertags = [str(t).strip() for t in raw_tags if str(t).strip()]
    else:
        gamertags = load_lines(DEFAULT_LIST_FILE)

    if not gamertags:
        return jsonify({"ok": False, "error": "No gamertags found in request or list.txt."}), 400

    proxies = load_lines(DEFAULT_PROXY_FILE, limit=proxy_limit if proxy_limit > 0 else None)
    state.reset(total=len(gamertags))

    thread = threading.Thread(
        target=_worker_entry,
        args=(gamertags, proxies, url, concurrency, timeout, max_retries),
        daemon=True,
    )
    state._thread = thread
    thread.start()

    return jsonify(
        {
            "ok": True,
            "total": len(gamertags),
            "proxies_loaded": len(proxies),
            "concurrency": concurrency,
            "timeout": timeout,
        }
    )


@app.route("/api/stop", methods=["POST"])
def api_stop():
    if not state.running:
        return jsonify({"ok": False, "error": "No active check to stop."}), 400
    state.request_stop()
    return jsonify({"ok": True, "message": "Stop requested."})


@app.route("/api/status", methods=["GET"])
def api_status():
    return jsonify({"ok": True, **state.snapshot(active_api)})


if __name__ == "__main__":
    port = int(os.getenv("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
