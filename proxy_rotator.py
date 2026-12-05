import itertools
import threading
import time
from typing import Optional

import requests


class ProxyRotator:
    def __init__(
        self,
        proxy_file: str = "proxy.txt",
        max_failures: int = 2,
        max_proxies: int = 40,
    ):
        self.lock = threading.Lock()
        self.max_failures = max_failures
        self.max_proxies = max_proxies
        self.proxy_file = proxy_file
        self.proxies = self._load_proxies(proxy_file)

        if not self.proxies:
            raise ValueError("No proxies found in proxy.txt")

        self.failure_counts = {proxy: 0 for proxy in self.proxies}
        self.cycle = itertools.cycle(self.proxies)

    def _load_proxies(self, path: str) -> list[str]:
        proxies = []

        with open(path, "r", encoding="utf-8") as file:
            for raw in file:
                line = raw.strip()

                if not line or line.startswith("#"):
                    continue

                if "://" in line:
                    proxy = line
                elif "@" in line:
                    credentials, hostport = line.rsplit("@", 1)
                    proxy = f"http://{credentials}@{hostport}"
                else:
                    proxy = f"http://{line}"

                if proxy not in proxies:
                    proxies.append(proxy)
                    if self.max_proxies and len(proxies) >= self.max_proxies:
                        break

        return proxies

    def reload(self) -> None:
        with self.lock:
            self.proxies = self._load_proxies(self.proxy_file)
            self.failure_counts = {proxy: 0 for proxy in self.proxies}
            self.cycle = itertools.cycle(self.proxies)

    @property
    def alive_count(self) -> int:
        with self.lock:
            return sum(
                1
                for proxy in self.proxies
                if self.failure_counts.get(proxy, 0) < self.max_failures
            )

    def next_proxy(self) -> str:
        with self.lock:
            for _ in range(len(self.proxies)):
                proxy = next(self.cycle)

                if self.failure_counts.get(proxy, 0) < self.max_failures:
                    return proxy

            self.failure_counts = {proxy: 0 for proxy in self.proxies}
            return next(self.cycle)

    def mark_success(self, proxy: str) -> None:
        with self.lock:
            self.failure_counts[proxy] = 0

    def mark_failure(self, proxy: str, weight: int = 1) -> None:
        with self.lock:
            self.failure_counts[proxy] = self.failure_counts.get(proxy, 0) + weight

    def request(
        self,
        method: str,
        url: str,
        *,
        retries: int = 2,
        timeout: int = 5,
        headers: Optional[dict] = None,
        **kwargs,
    ) -> requests.Response:
        last_error = None

        for attempt in range(retries):
            proxy = self.next_proxy()
            proxies = {
                "http": proxy,
                "https": proxy,
            }

            try:
                response = requests.request(
                    method,
                    url,
                    proxies=proxies,
                    timeout=timeout,
                    headers=headers,
                    **kwargs,
                )

                if response.status_code == 429:
                    retry_after = response.headers.get("Retry-After")
                    if retry_after:
                        try:
                            wait_time = min(float(retry_after), 2.0)
                        except ValueError:
                            wait_time = 0.5
                        time.sleep(max(0.0, wait_time))

                if response.status_code < 500:
                    self.mark_success(proxy)
                    return response

                self.mark_failure(proxy)
                last_error = RuntimeError(f"HTTP {response.status_code}")

            except requests.RequestException as error:
                self.mark_failure(proxy)
                last_error = error

            if attempt + 1 < retries:
                time.sleep(0.25 * (attempt + 1))

        raise RuntimeError(f"Request failed after {retries} attempts: {last_error}")
