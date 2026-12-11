#!/usr/bin/env python3
"""Throttled, resumable manual compaction of per-shard YugabyteDB indexes.

Use it when an index carries many obsolete (tombstoned) keys after a bulk
rewrite, e.g. a bulk rescore rewrites url_score / url_score_updated_at on
billions of rows and the url_state_current_* score indexes keep the old keys
until a full compaction. See docs/12-bulk-rescore-and-compaction.md.

Runs on a host that has the `yugabyte` container (docker group is enough):

    python3 scripts/yb_compact.py --masters H1:7100,H2:7100,H3:7100 \
        --tservers H1,H3,H4 --loki http://HOST:3100 --dry-run
    python3 scripts/yb_compact.py ... --pilot           # one table, then exit
    python3 scripts/yb_compact.py ... --concurrency 2   # in tmux; resumable

Tables come from `yb-admin list_tables include_table_id`, matched against
--family regexes (default: the three score/accounting index families). The
order rotates families and spreads shards (stride 97), so consecutive tables
land on different tablets. Before each table it waits until:
  - no STOP file (exit) and no PAUSE file in --work-dir, no --pause-marker
  - fewer than --concurrency full compactions running on any tserver
  - every tserver uses at most --max-cores cores (cpu_utime + cpu_stime)
  - this host's tserver fds are below --fd-max of its limit
  - with --loki: production DB errors (10 min) <= --max-prod-errors and
    offerer peek_shard p90 (10 min) <= --max-peek-p90 s
After each table it sleeps so compaction is at most --duty of wall time.

`compact_table_by_id` sometimes hangs in "Timed out waiting for FlushTables"
although every tablet finished within seconds. After a timeout the table is
counted as done only when compaction_status shows an admin request at/after
the start and a completed full compaction after that (verified_by_status).

Progress: done.txt (resumable), JSON log lines: compact.log, both in --work-dir.
Stop: touch <work-dir>/STOP. Pause: touch <work-dir>/PAUSE.
"""
from __future__ import annotations

import argparse
import calendar
import json
import os
import re
import subprocess
import threading
import time
import urllib.parse
import urllib.request

DEFAULT_FAMILIES = [
    r"idx_url_state_current_(\d{3})_golden_discovery_v1_selection",
    r"idx_url_event_counter_(\d{3})_acct_date",
    r"idx_url_state_current_(\d{3})_golden_discovery_v2_rescore",
]
SHARDS = 256
STRIDE = 97  # coprime with 256: visits every shard once per family

ERR_Q = ('sum(count_over_time({{service=~"ingestor|offerer|golden_discovery_ranker_v1|gc|router|extractor|'
         'sitemap_patrol|sitemap_discover|stats"{host}}} |~ "(?i)statement.timeout|connection refused|'
         'starting up|server closed the connection|could not connect" [10m]))')
PEEK_Q = ('quantile_over_time(0.9, {{service="offerer"{host}}} |= "offer.peek_shard" | json '
          '| unwrap elapsed_sec | __error__="" [10m]) by (service)')


def parse_list_tables(text: str, families: list[str], database: str) -> dict[str, dict[int, tuple[str, str]]]:
    """{family regex: {shard: (table_id, name)}} from `list_tables include_table_id` output.

    Lines look like: crawlerdb.<name> [ysql_schema=public] [<table_id>] <table_id>
    """
    out: dict[str, dict[int, tuple[str, str]]] = {f: {} for f in families}
    pats = [(f, re.compile(rf"^{re.escape(database)}\.({f})\s.*\[([0-9a-f]{{32}})\]")) for f in families]
    for line in text.splitlines():
        for fam, pat in pats:
            m = pat.match(line.strip())
            if m:
                out[fam][int(m.group(2))] = (m.group(3), m.group(1))
    return out


def rotation(tables: dict[str, dict[int, tuple[str, str]]], families: list[str]) -> list[tuple[str, str]]:
    """Interleave families; family k starts SHARDS*k/len(families) steps later; shards spread by STRIDE."""
    order = []
    offsets = {f: (SHARDS * k) // len(families) for k, f in enumerate(families)}
    for i in range(SHARDS):
        for f in families:
            shard = ((i + offsets[f]) * STRIDE) % SHARDS
            if shard in tables[f]:
                order.append(tables[f][shard])
    return order


def parse_compaction_status(text: str) -> tuple[bool, int | None, int | None]:
    """(no full compaction running, last admin request epoch, last full completion epoch). Times are UTC."""
    def ts(label):
        m = re.search(label + r": (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", text)
        return calendar.timegm(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")) if m else None
    return ("No full compaction taking place" in text,
            ts("Last admin compaction request time"), ts("Last full compaction completion time"))


def finished_since(text: str, t0: float) -> bool:
    idle, req, done = parse_compaction_status(text)
    return bool(idle and req and done and req >= t0 - 5 and done >= req)


def sleep_after(dur: float, duty: float, gap_min: float) -> float:
    return max(gap_min, dur * (1 - duty) / duty)


class Runner:
    def __init__(self, a):
        self.a = a
        self.work = os.path.expanduser(a.work_dir)
        os.makedirs(self.work, exist_ok=True)
        self.lock = threading.Lock()
        self.host_sel = f',host="{a.loki_host}"' if a.loki_host else ""

    def log(self, **kw):
        kw["ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        line = json.dumps(kw)
        print(line, flush=True)
        with self.lock, open(os.path.join(self.work, "compact.log"), "a") as f:
            f.write(line + "\n")

    def yb_admin(self, *args, timeout=120):
        return subprocess.run(["docker", "exec", self.a.container, "yb-admin", "--master_addresses", self.a.masters,
                               *args], capture_output=True, text=True, timeout=timeout)

    def metrics(self, host, names):
        url = f"http://{host}:{self.a.tserver_web_port}/prometheus-metrics?metrics={','.join(names)}"
        out = {}
        with urllib.request.urlopen(url, timeout=30) as r:
            for line in r.read().decode().splitlines():
                if line.startswith("#") or 'metric_id="yb.tabletserver"' not in line:
                    continue
                parts = line.rsplit(" ", 2)
                out[line.split("{", 1)[0]] = (float(parts[1]), float(parts[2]))  # value, ts_ms
        return out

    def cpu_cores(self):
        names = ["cpu_utime", "cpu_stime"]
        a = {h: self.metrics(h, names) for h in self.a.tservers}
        time.sleep(self.a.cpu_window)
        b = {h: self.metrics(h, names) for h in self.a.tservers}
        res = {}
        for h in self.a.tservers:
            used = sum(b[h][m][0] - a[h][m][0] for m in names)
            dt = b[h]["cpu_utime"][1] - a[h]["cpu_utime"][1]
            res[h] = round(used / dt, 1) if dt > 0 else 0.0
        return res

    def running_full_compactions(self):
        key = "threads_running_full_compaction"
        return {h: int(self.metrics(h, [key]).get(key, (0, 0))[0]) for h in self.a.tservers}

    def fd_ratio_local(self):
        cmd = ["docker", "exec", "-u", "0", self.a.container, "sh", "-c",
               'p=$(pgrep -f bin/yb-tserver | head -1); ls /proc/$p/fd | wc -l; grep "Max open files" /proc/$p/limits']
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=60).stdout.split()
        return int(out[0]) / int(out[4])

    def loki_value(self, query, default):
        url = self.a.loki.rstrip("/") + "/loki/api/v1/query?" + urllib.parse.urlencode({"query": query})
        with urllib.request.urlopen(url, timeout=60) as r:
            res = json.load(r)["data"]["result"]
        return float(res[0]["value"][1]) if res else default

    def blockers(self):
        a = self.a
        if os.path.exists(os.path.join(self.work, "STOP")):
            return "STOP"
        why = []
        if os.path.exists(os.path.join(self.work, "PAUSE")):
            why.append("PAUSE file")
        if a.pause_marker and os.path.exists(os.path.expanduser(a.pause_marker)):
            why.append(f"pause marker {a.pause_marker}")
        checks = [
            ("full compactions", lambda: self.running_full_compactions(),
             lambda v: max(v.values()) >= a.concurrency),
            ("cpu cores", self.cpu_cores, lambda v: max(v.values()) > a.max_cores),
            ("fd ratio", self.fd_ratio_local, lambda v: v > a.fd_max),
        ]
        if a.loki:
            checks += [
                ("prod db errors/10m", lambda: self.loki_value(ERR_Q.format(host=self.host_sel), 0.0),
                 lambda v: v > a.max_prod_errors),
                ("offerer peek p90 s", lambda: self.loki_value(PEEK_Q.format(host=self.host_sel), 0.0),
                 lambda v: v > a.max_peek_p90),
            ]
        for label, read, bad in checks:
            try:
                v = read()
                if bad(v):
                    why.append(f"{label} {v}")
            except Exception as e:  # an unreadable guard blocks: never compact blind
                why.append(f"{label} error {e}")
        return why

    def load_order(self):
        p = self.yb_admin("list_tables", "include_table_id", timeout=300)
        tables = parse_list_tables(p.stdout, self.a.family, self.a.database)
        for fam, found in tables.items():
            if not found:
                raise SystemExit(f"no table matches family {fam!r} in {self.a.database}")
        return rotation(tables, self.a.family)

    def run(self):
        a = self.a
        done_path = os.path.join(self.work, "done.txt")
        done = set(l.split()[0] for l in open(done_path)) if os.path.exists(done_path) else set()
        order = self.load_order()
        queue = [t for t in order if t[0] not in done]
        self.log(event="start", pending=len(queue), done=len(done), total=len(order), args=vars(a))
        if a.dry_run:
            for tid, name in queue[:20]:
                print(tid, name)
            self.log(event="dry_run", blockers=self.blockers())
            return
        st = {"n": 0, "fails": 0, "stop": False}

        def worker(wid):
            try:
                _worker(wid)
            except Exception as e:  # a crashed worker must stop the run, not look like completion
                self.log(event="abort", worker=wid, reason=f"worker exception: {e!r}"[:300])
                st["stop"] = True

        def _worker(wid):
            while True:
                with self.lock:
                    if st["stop"] or not queue or (a.limit and st["n"] >= a.limit):
                        return
                    tid, name = queue.pop(0)
                    st["n"] += 1
                waited = 0
                while True:
                    why = self.blockers()
                    if why == "STOP":
                        self.log(event="stop_file", worker=wid)
                        st["stop"] = True
                        return
                    if not why:
                        break
                    if waited % 600 == 0:
                        self.log(event="wait", worker=wid, table=name, why=why)
                    time.sleep(60)
                    waited += 60
                t0 = time.time()
                try:
                    p = self.yb_admin("compact_table_by_id", tid, str(a.timeout), timeout=a.timeout + 60)
                    rc, out = p.returncode, (p.stdout + p.stderr).strip()[-300:]
                except subprocess.TimeoutExpired:
                    rc, out = -1, "client timeout"
                dur = time.time() - t0
                ok, verified = rc == 0, False
                if not ok:
                    status = self.yb_admin("compaction_status", f"ysql.{a.database}", name)
                    verified = ok = finished_since(status.stdout, t0)
                self.log(event="compacted" if ok else "compact_failed", worker=wid, table=name, table_id=tid,
                         sec=round(dur, 1), rc=rc, verified_by_status=verified, out=out)
                # Decide under the lock, log after releasing it: log() takes the
                # same non-reentrant lock.
                abort = False
                with self.lock:
                    if ok:
                        with open(done_path, "a") as f:
                            f.write(f"{tid} {name} {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} {dur:.0f}\n")
                        st["fails"] = 0
                    else:
                        st["fails"] += 1
                        if st["fails"] >= 3:
                            st["stop"] = abort = True
                if abort:
                    self.log(event="abort", worker=wid, reason="3 consecutive failures")
                    return
                if a.pilot:
                    st["stop"] = True
                    return
                time.sleep(sleep_after(dur, a.duty, a.gap_min))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(a.concurrency)]
        for t in threads:
            t.start()
            time.sleep(5)  # stagger starts
        for t in threads:
            t.join()
        if not st["stop"] and not queue:
            self.log(event="all_done")
        elif a.pilot or (a.limit and st["n"] >= a.limit):
            self.log(event="limit_reached", n=st["n"])


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--masters", required=True, help="yb-master addresses, host:7100,...")
    ap.add_argument("--tservers", required=True, type=lambda s: [h for h in s.split(",") if h],
                    help="tserver hosts for the CPU / running-compaction guards (web UI port --tserver-web-port)")
    ap.add_argument("--tserver-web-port", type=int, default=9000)
    ap.add_argument("--container", default="yugabyte")
    ap.add_argument("--database", default="crawlerdb")
    ap.add_argument("--family", action="append", help="table-name regex with one (\\d{3}) shard group; repeatable "
                    "(default: v1_selection, acct_date, v2_rescore)")
    ap.add_argument("--work-dir", default="~/yb-compact")
    ap.add_argument("--pause-marker", help="extra file that pauses the run while it exists (e.g. a guard's marker)")
    ap.add_argument("--loki", help="Loki base URL; enables the production error and offerer peek guards")
    ap.add_argument("--loki-host", help="Loki host label of the production services (e.g. the pipeline host)")
    ap.add_argument("--dry-run", action="store_true", help="list the first pending tables and the guard readings")
    ap.add_argument("--pilot", action="store_true", help="compact only the first pending table, then exit")
    ap.add_argument("--limit", type=int, default=0, help="stop after N tables (0 = all)")
    ap.add_argument("--concurrency", type=int, default=1, help="tables compacted at the same time")
    ap.add_argument("--max-cores", type=float, default=72.0)
    ap.add_argument("--cpu-window", type=int, default=20, help="seconds of cpu sampling per guard check")
    ap.add_argument("--fd-max", type=float, default=0.5)
    ap.add_argument("--max-prod-errors", type=int, default=30)
    ap.add_argument("--max-peek-p90", type=float, default=3.0)
    ap.add_argument("--duty", type=float, default=0.5)
    ap.add_argument("--gap-min", type=int, default=60)
    ap.add_argument("--timeout", type=int, default=300, help="compact_table_by_id timeout (s)")
    a = ap.parse_args(argv)
    a.family = a.family or DEFAULT_FAMILIES
    for f in a.family:
        if re.compile(f).groups != 1:
            ap.error(f"--family {f!r} needs exactly one capture group (the 3-digit shard)")
    return a


if __name__ == "__main__":
    Runner(parse_args()).run()
