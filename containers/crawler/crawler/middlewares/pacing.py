"""Rate-limit worker-wide admission before taking a shared site lease."""
import asyncio
import math
from time import monotonic

from scrapy.exceptions import NotConfigured


class PacingMiddleware:
    @classmethod
    def from_crawler(cls, crawler):
        return cls(crawler.settings.getfloat("MAX_REQUEST_STARTS_PER_SECOND"))

    def __init__(self, rate):
        if not rate:
            raise NotConfigured
        if not math.isfinite(rate) or rate < 0:
            raise ValueError("Maximum request rate must be finite and nonnegative")
        self.interval = 1 / rate
        self.lock = asyncio.Lock()
        self.next_start = 0.0

    async def process_request(self, request):
        arrival = monotonic()
        async with self.lock:
            due = self.next_start
            while (now := monotonic()) < due:
                await asyncio.sleep(due - now)
            # Recover up to three missed ticks for work already waiting.
            # Fresh arrivals cannot spend credit earned while idle.
            self.next_start = max(arrival, due, now - 3 * self.interval) + self.interval
