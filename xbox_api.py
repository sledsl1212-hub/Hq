import asyncio
import itertools
import json
import re
from typing import Any, Dict, List, Optional, Tuple
import aiohttp


class ProxyPool:
    """Async-safe round-robin proxy pool with failure tracking and eviction."""

    def __init__(self, proxies: Optional[List[str]] = None, max_failures: int = 3):
        self._lock = asyncio.Lock()
        self.max_failures = max_failures
        self._proxies: List[str] = []
        self._failures: Dict[str, int] = {}
        self._cycle = itertools.cycle([])
        if proxies:
            self.load_proxies(proxies)

    def load_proxies(self, proxies: List[str]):
        cleaned = [p.strip() for p in proxies if p and p.strip()]
        self._proxies = list(dict.fromkeys(cleaned))
        self._failures = {p: 0 for p in self._proxies}
        self._cycle = itertools.cycle(self._proxies) if self._proxies else itertools.cycle([])

    async def get_proxy(self) -> Optional[str]:
        async with self._lock:
            if not self._proxies:
                return None
            for _ in range(len(self._proxies)):
                proxy = next(self._cycle)
                if self._failures.get(proxy, 0) < self.max_failures:
                    return proxy
            return None

    async def report_success(self, proxy: Optional[str]):
        if not proxy:
            return
        async with self._lock:
            if proxy in self._failures:
                self._failures[proxy] = 0

    async def report_failure(self, proxy: Optional[str]):
        if not proxy:
            return
        async with self._lock:
            if proxy not in self._failures:
                return
            self._failures[proxy] += 1
            if self._failures[proxy] >= self.max_failures and proxy in self._proxies:
                self._proxies.remove(proxy)
                self._cycle = itertools.cycle(self._proxies) if self._proxies else itertools.cycle([])


class XboxAPI:
    """Async Xbox gamertag checker with concurrency control and proxy support."""

    GAMERTAG_REGEX = re.compile(r"^[A-Za-z][A-Za-z0-9 ]{0,14}$")

    def __init__(
        self,
        url: str = "https://www.gamertagavailability.com/",
        proxies: Optional[List[str]] = None,
        concurrency: int = 5,
        timeout: int = 15,
        max_retries: int = 2,
    ):
        self.url = url
        self.proxy_pool = ProxyPool(proxies=proxies)
        self.semaphore = asyncio.Semaphore(max(1, concurrency))
        self.timeout = aiohttp.ClientTimeout(total=timeout)
        self.max_retries = max_retries
        self._session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def start(self):
        if self._session is None or self._session.closed:
            headers = {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/124.0.0.0 Safari/537.36"
                ),
                "Accept": "application/json, text/plain, text/html;q=0.9,*/*;q=0.8",
            }
            self._session = aiohttp.ClientSession(headers=headers, timeout=self.timeout)

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    @staticmethod
    def validate_gamertag(gamertag: str) -> Tuple[bool, str]:
        if not gamertag or not gamertag.strip():
            return False, "Empty gamertag"
        tag = gamertag.strip()
        if len(tag) > 15:
            return False, "Exceeds 15 characters"
        if tag.startswith(" ") or tag.endswith(" "):
            return False, "Cannot start or end with a space"
        if "  " in tag:
            return False, "Consecutive spaces are not allowed"
        if not XboxAPI.GAMERTAG_REGEX.match(tag):
            return False, "Invalid characters or must start with a letter"
        return True, "Valid"

    def _parse_json_status(self, data: Any, http_status: int) -> Optional[Tuple[str, str]]:
        if not isinstance(data, dict):
            return None
        for key in ("status", "availability", "state", "result"):
            val = data.get(key)
            if isinstance(val, str):
                v = val.strip().lower()
                if v in ("available", "free", "open", "unclaimed"):
                    return "available", f"Available (HTTP {http_status})"
                if v in ("taken", "unavailable", "claimed", "exists", "in_use", "in use"):
                    return "taken", f"Taken (HTTP {http_status})"
        for key in ("available", "is_available", "isAvailable"):
            val = data.get(key)
            if isinstance(val, bool):
                return (
                    ("available", f"Available (HTTP {http_status})")
                    if val
                    else ("taken", f"Taken (HTTP {http_status})")
                )
        return None

    def _interpret_status(self, body_text: str, http_status: int = 200) -> Tuple[str, str]:
        lowered = body_text.lower()
        if "cf-browser-verification" in lowered or "challenge-platform" in lowered or "just a moment..." in lowered:
            return "blocked", f"Cloudflare challenge (HTTP {http_status})"
        if "captcha" in lowered or "g-recaptcha" in lowered or "h-captcha" in lowered:
            return "captcha", f"CAPTCHA challenge (HTTP {http_status})"

        stripped = body_text.strip()
        if stripped.startswith("{") or stripped.startswith("["):
            try:
                parsed = json.loads(stripped)
                json_res = self._parse_json_status(parsed, http_status)
                if json_res:
                    return json_res
            except json.JSONDecodeError:
                pass

        snippet = " ".join(body_text.split())[:180]
        return "unknown", f"HTTP {http_status} | {snippet or 'empty body'}"

    async def check_gamertag(self, gamertag: str) -> Dict[str, str]:
        valid, reason = self.validate_gamertag(gamertag)
        if not valid:
            return {"gamertag": gamertag, "status": "invalid", "detail": reason}

        if self._session is None or self._session.closed:
            await self.start()

        async with self.semaphore:
            last_error = "Unknown error"
            for attempt in range(self.max_retries + 1):
                proxy = await self.proxy_pool.get_proxy()
                try:
                    async with self._session.get(
                        self.url,
                        params={"q": gamertag},
                        proxy=proxy,
                    ) as resp:
                        status_code = resp.status
                        body = await resp.text(errors="replace")

                        if status_code == 429:
                            await self.proxy_pool.report_failure(proxy)
                            last_error = "Rate limited (HTTP 429)"
                            await asyncio.sleep(1.5 * (attempt + 1))
                            continue

                        if status_code >= 500:
                            await self.proxy_pool.report_failure(proxy)
                            last_error = f"Server error (HTTP {status_code})"
                            await asyncio.sleep(0.5 * (attempt + 1))
                            continue

                        status, detail = self._interpret_status(body, status_code)
                        if status in ("blocked", "captcha"):
                            await self.proxy_pool.report_failure(proxy)
                            return {
                                "gamertag": gamertag,
                                "status": status,
                                "detail": detail,
                                "proxy": proxy or "direct",
                            }

                        await self.proxy_pool.report_success(proxy)
                        return {
                            "gamertag": gamertag,
                            "status": status,
                            "detail": detail,
                            "proxy": proxy or "direct",
                        }

                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    await self.proxy_pool.report_failure(proxy)
                    last_error = f"{type(exc).__name__}: {exc}"
                    if attempt < self.max_retries:
                        await asyncio.sleep(0.5 * (attempt + 1))

            return {
                "gamertag": gamertag,
                "status": "error",
                "detail": last_error,
            }

    async def check_bulk(self, gamertags: List[str]) -> List[Dict[str, str]]:
        tasks = [asyncio.create_task(self.check_gamertag(tag)) for tag in gamertags]
        return await asyncio.gather(*tasks)
