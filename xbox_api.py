import asyncio
import itertools
import re
from html.parser import HTMLParser
from typing import Dict, List, Optional, Tuple
import aiohttp


class ResultParser(HTMLParser):
    """Parses HTML response to extract gamertag availability status."""

    def __init__(self):
        super().__init__()
        self._in_yres = False
        self._chunks: List[str] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]):
        if tag.lower() == "div":
            attr_dict = dict(attrs)
            if attr_dict.get("id") == "yres":
                self._in_yres = True
                self._chunks = []

    def handle_endtag(self, tag: str):
        if tag.lower() == "div" and self._in_yres:
            self._in_yres = False

    def handle_data(self, data: str):
        if self._in_yres:
            self._chunks.append(data)

    def get_text(self) -> str:
        return " ".join(" ".join(self._chunks).split()).strip()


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
        url: str,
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
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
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

    def _interpret_status(self, html_text: str) -> Tuple[str, str]:
        lowered = html_text.lower()
        if "cf-browser-verification" in lowered or "challenge-platform" in lowered or "just a moment..." in lowered:
            return "blocked", "Cloudflare challenge detected"
        if "captcha" in lowered or "g-recaptcha" in lowered or "h-captcha" in lowered:
            return "captcha", "CAPTCHA challenge detected"

        parser = ResultParser()
        parser.feed(html_text)
        extracted = parser.get_text()
        target = extracted.lower() if extracted else lowered

        if any(phrase in target for phrase in ["available", "not taken", "is free"]):
            return "available", extracted or "Gamertag appears available"
        if any(phrase in target for phrase in ["taken", "unavailable", "in use", "already exists"]):
            return "taken", extracted or "Gamertag is taken"
        return "unknown", extracted or "Could not determine status from response"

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

                        status, detail = self._interpret_status(body)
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
