"""Lifecycle hooks for the crawler and its spawned workers."""
import gc
import os
import signal
import sys


def initialize_worker(parent_pid: int):
    if sys.platform == "linux":
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        prctl = libc.prctl
        prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong,
                          ctypes.c_ulong, ctypes.c_ulong]
        prctl.restype = ctypes.c_int
        if prctl(1, signal.SIGKILL, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
        # Parent death before prctl() is not delivered retrospectively.
        if os.getppid() != parent_pid:
            os.kill(os.getpid(), signal.SIGKILL)
    # Supervisor sends TERM to the parent, then group KILL after its timeout.
    signal.signal(signal.SIGINT, signal.SIG_IGN)


class CrawlerGC:
    """Tune generation zero only in the process running the Scrapy engine."""

    @classmethod
    def from_crawler(cls, crawler):
        from scrapy import signals
        from scrapy.exceptions import NotConfigured

        if crawler.settings.get("GC_THRESHOLD0") is None:
            raise NotConfigured
        threshold = crawler.settings.getint("GC_THRESHOLD0")
        if threshold <= 0:
            raise ValueError("GC_THRESHOLD0 must be positive")
        extension = cls(threshold)
        crawler.signals.connect(extension.start, signal=signals.engine_started)
        crawler.signals.connect(extension.stop, signal=signals.engine_stopped)
        return extension

    def __init__(self, threshold):
        self.threshold = threshold
        self.previous = None

    def start(self):
        self.previous = gc.get_threshold()
        gc.set_threshold(self.threshold, *self.previous[1:])

    def stop(self):
        if self.previous is not None:
            gc.set_threshold(*self.previous)
            self.previous = None
