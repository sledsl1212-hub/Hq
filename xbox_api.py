import asyncio
import itertools
import re
from typing import Dict, List, Optional, Tuple

from playwright.async_api import (
    async_playwright,
    TimeoutError as PlaywrightTimeoutError,
)

SITE_URL = "https://www.gamertagavailability.com/"
MIN_WORD_LENGTH = 1
MAX_WORD_LENGTH = 15

CHROMIUM_ARGS = [
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--disable-dev-shm-usage",
    "--disable-gpu",
    "--disable-software-rasterizer",
    "--no-zygote",
    "--disable-extensions",
    "--disable-background-networking",
    "--disable-default-apps",
    "--disable-sync",
    "--disable-translate",
    "--hide-scrollbars",
    "--metrics-recording-only",
    "--mute-audio",
    "--no-first-run",
    "--safebrowsing-disable-auto-update",
]


def clean_text(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip().lower()


def classify_result(text: str, gamertag: str) -> str:
    cleaned_body = clean_text(text)
    tag = clean_text(gamertag)

    if not cleaned_body or not tag:
        return "unknown"

    if tag not in cleaned_body:
        return "unknown"

    taken_phrases = [
        "not available",
        "already taken",
        "is unavailable",
        "gamertag is taken",
        "is invalid",
        "cannot be used",
        "can't be used",
    ]
    if any(phrase in cleaned_body for phrase in taken_phrases):
        return "taken"

    reserved_phrases = [
        "reserved",
        "restricted",
        "not eligible",
        "gamertag is blocked",
    ]
    if any(phrase in cleaned_body for phrase in reserved_phrases):
        return "reserved"

    available_phrases = [
        "seems to be available",
        "appears to be available",
        "is available",
        "currently available",
    ]
    if any(phrase in cleaned_body for phrase in available_phrases):
        return "available"

    return "unknown"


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

    @staticmethod
    def to_playwright_proxy(proxy_url: Optional[str]) -> Optional[Dict[str, str]]:
        if not proxy_url:
            return None
        return {"server": proxy_url}


class XboxAPI:
    """Playwright-backed Xbox gamertag checker compatible with the Flask worker."""

    GAMERTAG_REGEX = re.compile(
        rf"^[A-Za-z][A-Za-z0-9 ]{{{max(0, MIN_WORD_LENGTH - 1)},{MAX_WORD_LENGTH - 1}}}$"
    )

    def __init__(
        self,
        url: str = SITE_URL,
        proxies: Optional[List[str]] = None,
        concurrency: int = 1,
        timeout: int = 30,
        max_retries: int = 1,
        request_interval: float = 0.5,
    ):
        self.url = (url or SITE_URL).strip()
        self.proxy_pool = ProxyPool(proxies=proxies)
        self.semaphore = asyncio.Semaphore(max(1, concurrency))
        self.timeout_ms = max(5, timeout) * 1000
        self.max_retries = max_retries
        self.request_interval = request_interval

        self._playwright = None
        self._browser = None
        self._start_lock = asyncio.Lock()
        self._rate_lock = asyncio.Lock()
        self._last_request = 0.0

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def start(self):
        async with self._start_lock:
            if self._browser is not None:
                return
            try:
                self._playwright = await async_playwright().start()
                self._browser = await self._playwright.chromium.launch(
                    headless=True,
                    args=CHROMIUM_ARGS,
                )
            except Exception as exc:
                await self._cleanup_browser_only()
                raise RuntimeError(f"Chromium launch failed: {exc}") from exc

    async def _cleanup_browser_only(self):
        if self._browser is not None:
            try:
                await self._browser.close()
            except Exception:
                pass
            self._browser = None
        if self._playwright is not None:
            try:
                await self._playwright.stop()
            except Exception:
                pass
            self._playwright = None

    async def close(self):
        async with self._start_lock:
            await self._cleanup_browser_only()

    async def wait_for_slot(self):
        async with self._rate_lock:
            loop = asyncio.get_running_loop()
            elapsed = loop.time() - self._last_request
            if elapsed < self.request_interval:
                await asyncio.sleep(self.request_interval - elapsed)
            self._last_request = loop.time()

    @staticmethod
    def validate_gamertag(gamertag: str) -> Tuple[bool, str]:
        if not isinstance(gamertag, str) or not gamertag.strip():
            return False, "Empty gamertag"
        tag = gamertag.strip()
        if len(tag) < MIN_WORD_LENGTH or len(tag) > MAX_WORD_LENGTH:
            return False, f"Length must be {MIN_WORD_LENGTH}-{MAX_WORD_LENGTH} characters"
        if tag.startswith(" ") or tag.endswith(" "):
            return False, "Cannot start or end with a space"
        if "  " in tag:
            return False, "Consecutive spaces are not allowed"
        if not XboxAPI.GAMERTAG_REGEX.match(tag):
            return False, "Invalid characters or must start with a letter"
        return True, "Valid"

    @staticmethod
    def is_challenge(text: str) -> bool:
        markers = [
            "captcha",
            "verify you are human",
            "access denied",
            "temporarily blocked",
            "security challenge",
            "just a moment...",
        ]
        cleaned = clean_text(text)
        return any(marker in cleaned for marker in markers)

    async def _single_attempt(self, gamertag: str, proxy: Optional[str]) -> Tuple[str, str]:
        await self.start()
        await self.wait_for_slot()

        context = None
        page = None
        try:
            context = await self._browser.new_context(
                proxy=self.proxy_pool.to_playwright_proxy(proxy)
            )
            page = await context.new_page()
            page.set_default_timeout(self.timeout_ms)

            await page.goto(self.url, wait_until="domcontentloaded")

            inputs = page.locator('input[type="text"], input:not([type])')
            target_input = None
            for i in range(await inputs.count()):
                field = inputs.nth(i)
                if await field.is_visible():
                    target_input = field
                    break

            if target_input is None:
                return "unknown", "Input field not found on page"

            await target_input.fill(gamertag)

            form = target_input.locator("xpath=ancestor::form")
            if await form.count():
                submit = form.locator('button[type="submit"], input[type="submit"]')
                if await submit.count():
                    await submit.first.click()
                else:
                    await target_input.press("Enter")
            else:
                await target_input.press("Enter")

            try:
                await page.wait_for_function(
                    """
                    (tag) => {
                        const text = (document.body?.innerText || "").toLowerCase();
                        const hasTag = text.includes(tag);
                        const hasStatus =
                            text.includes("not available") ||
                            text.includes("already taken") ||
                            text.includes("unavailable") ||
                            text.includes("is available") ||
                            text.includes("reserved") ||
                            text.includes("restricted");
                        return hasTag && hasStatus;
                    }
                    """,
                    arg=gamertag.strip().lower(),
                    timeout=min(12_000, self.timeout_ms),
                )
            except PlaywrightTimeoutError:
                pass

            raw_body = await page.locator("body").inner_text()
            if self.is_challenge(raw_body):
                return "blocked", "Bot / challenge page detected"

            status = classify_result(raw_body, gamertag)
            detail_map = {
                "available": "Available (Playwright)",
                "taken": "Taken (Playwright)",
                "reserved": "Reserved / Restricted (Playwright)",
                "unknown": f"Unmatched | {clean_text(raw_body)[:140] or 'empty body'}",
            }
            return status, detail_map.get(status, "Unknown")

        finally:
            if page is not None:
                try:
                    await page.close()
                except Exception:
                    pass
            if context is not None:
                try:
                    await context.close()
                except Exception:
                    pass

    async def check_gamertag(self, gamertag: str) -> Dict[str, str]:
        valid, reason = self.validate_gamertag(gamertag)
        if not valid:
            return {"gamertag": gamertag, "status": "invalid", "detail": reason}

        async with self.semaphore:
            last_error = "Unknown error"
            for attempt in range(self.max_retries + 1):
                proxy = await self.proxy_pool.get_proxy()
                try:
                    status, detail = await self._single_attempt(gamertag.strip(), proxy)
                    if status == "blocked":
                        await self.proxy_pool.report_failure(proxy)
                        return {
                            "gamertag": gamertag,
                            "status": status,
                            "detail": detail,
                            "proxy": proxy or "direct",
                        }

                    if status == "unknown" and attempt < self.max_retries:
                        last_error = detail
                        await asyncio.sleep(0.5 * (attempt + 1))
                        continue

                    await self.proxy_pool.report_success(proxy)
                    return {
                        "gamertag": gamertag,
                        "status": status,
                        "detail": detail,
                        "proxy": proxy or "direct",
                    }

                except PlaywrightTimeoutError:
                    await self.proxy_pool.report_failure(proxy)
                    last_error = "Playwright timeout"
                    if attempt < self.max_retries:
                        await asyncio.sleep(0.5 * (attempt + 1))
                except Exception as exc:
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
