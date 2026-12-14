"""Baseten FDE technical screen - practice problems with reference solutions.

Shaped like the reported format: one practical problem, built up in steps,
with follow-ups on streaming input, load, and failure handling.
Run:  python practice.py
Drill: delete a solution body, re-implement in 20-25 min while talking aloud.
"""
import asyncio
import json
import random
import time
from collections import defaultdict, deque


# ---------------------------------------------------------------------------
# 1. Dispatch a batch of inference requests with a per-model concurrency limit
#    Follow-ups: timeout, retry with backoff, one slow model must not starve
#    the others, input becomes a stream.
# ---------------------------------------------------------------------------
async def dispatch(requests, call_model, limits, default_limit=2,
                   timeout=1.0, max_retries=2, base_backoff=0.01):
    """requests: iterable of {"id", "model", "payload"}.
    Returns {id: {"ok": bool, "result"|"error": ...}}; never raises per request."""
    sems = defaultdict(lambda: asyncio.Semaphore(default_limit))
    for model, n in limits.items():
        sems[model] = asyncio.Semaphore(n)
    results = {}

    async def run_one(req):
        async with sems[req["model"]]:          # per-model isolation
            for attempt in range(max_retries + 1):
                try:
                    out = await asyncio.wait_for(
                        call_model(req["model"], req["payload"]), timeout)
                    results[req["id"]] = {"ok": True, "result": out}
                    return
                except (asyncio.TimeoutError, ConnectionError) as e:   # retryable
                    err = repr(e)
                    if attempt < max_retries:
                        await asyncio.sleep(base_backoff * 2 ** attempt
                                            * (1 + random.random()))  # jitter
                except Exception as e:                                 # not retryable
                    err = repr(e)
                    break
            results[req["id"]] = {"ok": False, "error": err}

    await asyncio.gather(*(run_one(r) for r in requests))
    return results


async def dispatch_stream(request_iter, call_model, limits, max_in_flight=100):
    """Follow-up: unbounded async stream. Bounded in-flight = backpressure."""
    gate = asyncio.Semaphore(max_in_flight)
    sems = {m: asyncio.Semaphore(n) for m, n in limits.items()}
    results, tasks = {}, set()

    async def run_one(req):
        try:
            async with sems[req["model"]]:
                results[req["id"]] = await call_model(req["model"], req["payload"])
        except Exception as e:
            results[req["id"]] = e
        finally:
            gate.release()

    async for req in request_iter:
        await gate.acquire()                    # stop reading when saturated
        t = asyncio.create_task(run_one(req))
        tasks.add(t)                            # keep a reference until done
        t.add_done_callback(tasks.discard)
    await asyncio.gather(*tasks)
    return results


# ---------------------------------------------------------------------------
# 2. Token-bucket rate limiter, per API key
#    Follow-ups: burst vs sustained rate, distributed (Redis + Lua), 429 with
#    Retry-After, memory growth from idle keys.
# ---------------------------------------------------------------------------
class RateLimiter:
    def __init__(self, rate, capacity, clock=time.monotonic):
        self.rate, self.capacity, self.clock = rate, capacity, clock
        self.buckets = {}                       # key -> (tokens, last_ts)

    def allow(self, key, cost=1.0):
        now = self.clock()
        tokens, last = self.buckets.get(key, (self.capacity, now))
        tokens = min(self.capacity, tokens + (now - last) * self.rate)
        ok = tokens >= cost
        self.buckets[key] = (tokens - cost if ok else tokens, now)
        return ok

    def retry_after(self, key, cost=1.0):
        tokens, _ = self.buckets.get(key, (self.capacity, 0))
        return max(0.0, (cost - tokens) / self.rate)


# ---------------------------------------------------------------------------
# 3. Dynamic batcher: flush at max_batch_size OR max_wait, whichever first
#    Follow-ups: per-item errors, why batching helps GPU throughput and hurts
#    tail latency, how to pick max_wait, variable-length inputs (padding).
# ---------------------------------------------------------------------------
class Batcher:
    def __init__(self, infer_batch, max_batch_size=8, max_wait=0.01):
        self.infer_batch = infer_batch          # async fn(list) -> list
        self.max_batch_size, self.max_wait = max_batch_size, max_wait
        self.queue = asyncio.Queue()
        self._worker = None

    async def predict(self, item):
        if self._worker is None:
            self._worker = asyncio.create_task(self._run())
        fut = asyncio.get_running_loop().create_future()
        await self.queue.put((item, fut))
        return await fut

    async def _run(self):
        loop = asyncio.get_running_loop()
        while True:
            batch = [await self.queue.get()]    # block for the first item
            deadline = loop.time() + self.max_wait
            while len(batch) < self.max_batch_size:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), remaining))
                except asyncio.TimeoutError:
                    break
            items, futs = zip(*batch)
            try:
                outs = await self.infer_batch(list(items))
                for f, o in zip(futs, outs):
                    if not f.done():
                        f.set_result(o)
            except Exception as e:              # fail the batch, keep the worker
                for f in futs:
                    if not f.done():
                        f.set_exception(e)


# ---------------------------------------------------------------------------
# 4. Parse request logs -> per-model count, error rate, p50/p95/p99 latency
#    Follow-ups: malformed lines, file too large for memory (stream it),
#    sliding window of the last N seconds, approximate quantiles.
# ---------------------------------------------------------------------------
def percentile(sorted_vals, p):
    if not sorted_vals:
        return None
    k = max(0, min(len(sorted_vals) - 1, round(p / 100 * (len(sorted_vals) - 1))))
    return sorted_vals[k]


def summarize(lines):
    """lines: iterable of JSON strings {"model", "latency_ms", "status"}."""
    lat, errors, total, bad = defaultdict(list), defaultdict(int), defaultdict(int), 0
    for line in lines:                          # iterable -> works on a file handle
        try:
            rec = json.loads(line)
            model, ms, status = rec["model"], float(rec["latency_ms"]), int(rec["status"])
        except (ValueError, KeyError, TypeError):
            bad += 1
            continue
        total[model] += 1
        if status >= 500:
            errors[model] += 1
        else:
            lat[model].append(ms)
    out = {}
    for m in total:
        v = sorted(lat[m])
        out[m] = {"count": total[m], "error_rate": errors[m] / total[m],
                  "p50": percentile(v, 50), "p95": percentile(v, 95),
                  "p99": percentile(v, 99)}
    return out, bad


class SlidingWindow:
    """Follow-up: stats over the last `window` seconds of a stream."""
    def __init__(self, window=60.0):
        self.window, self.events = window, deque()   # (ts, latency)

    def add(self, ts, latency_ms):
        self.events.append((ts, latency_ms))
        while self.events and self.events[0][0] <= ts - self.window:
            self.events.popleft()

    def p95(self):
        return percentile(sorted(l for _, l in self.events), 95)


# ---------------------------------------------------------------------------
# 5. Consume a streaming LLM response (SSE) -> text, TTFT, tokens/sec
#    Follow-ups: chunk split mid-line, [DONE] sentinel, malformed chunk,
#    client disconnect / cancellation, why TTFT and TPS are separate SLOs.
# ---------------------------------------------------------------------------
def parse_sse(chunks, clock=time.monotonic):
    """chunks: iterable of raw byte chunks, arbitrarily split."""
    start, first, n, text, buf = clock(), None, 0, [], b""
    for chunk in chunks:
        buf += chunk
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            line = line.strip()
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                break
            try:
                delta = json.loads(data)["choices"][0]["delta"].get("content")
            except (ValueError, KeyError, IndexError):
                continue
            if delta:
                first = first or clock()
                n += 1
                text.append(delta)
    end = clock()
    gen = end - first if first else 0
    return {"text": "".join(text),
            "ttft": (first - start) if first else None,
            "tps": (n - 1) / gen if gen > 0 and n > 1 else None,
            "chunks": n}


# ---------------------------------------------------------------------------
# 6. Route requests to the least-loaded replica; scale on queue depth
#    Follow-ups: cold start time, scale-to-zero, thrashing (cooldown),
#    cache-aware routing (same prefix -> same replica for KV-cache hits).
# ---------------------------------------------------------------------------
class Router:
    def __init__(self, replicas):
        self.load = {r: 0 for r in replicas}

    def acquire(self):
        r = min(self.load, key=self.load.get)
        self.load[r] += 1
        return r

    def release(self, r):
        self.load[r] -= 1


def desired_replicas(in_flight, target_per_replica, current, min_r=0, max_r=10,
                     scale_down_ok=True):
    want = -(-in_flight // target_per_replica)   # ceil
    want = max(min_r, min(max_r, want))
    if want < current and not scale_down_ok:     # cooldown window not elapsed
        return current
    return want


# ---------------------------------------------------------------------------
# 7. Simplified S-expression parser (reported Baseten coding round)
#    Constraints: one sequential pass, index-based, no split().
#    Part 1: atom.  Part 2: single-level list with strict error handling,
#    stop at the first invalid character.  Part 3: nested lists, recursive.
#
#    Error contract (agree on it out loud before coding Part 2):
#      - raise ParseError carrying the 0-based position and a reason
#      - parsing stops at the first error; no partial result is returned
#      - invalid = any char that is not whitespace, a paren, or an atom char;
#        also: missing "(", missing ")", stray ")", text after the closing ")",
#        empty input, and (Part 2 only) a nested "("
#    Grammar:
#      expr := atom | list
#      list := "(" { ws | expr } ")"
#      atom := one or more of [A-Za-z0-9] or _ - + * / . < > = ! ?
#    Each character is examined once: every helper takes an index and
#    returns the next index, so the pass never rewinds. O(n) time.
# ---------------------------------------------------------------------------
ATOM_PUNCT = "_-+*/.<>=!?"
WHITESPACE = " \t\n\r"


class ParseError(Exception):
    def __init__(self, pos, msg):
        super().__init__(f"{msg} at position {pos}")
        self.pos, self.msg = pos, msg


def is_atom_char(c):
    return c.isascii() and (c.isalnum() or c in ATOM_PUNCT)


def skip_ws(s, i):
    while i < len(s) and s[i] in WHITESPACE:
        i += 1
    return i


def to_value(text):
    """Numbers become int/float, everything else stays a symbol string."""
    for cast in (int, float):
        try:
            return cast(text)
        except ValueError:
            pass
    return text


# --- Part 1 ---------------------------------------------------------------
def parse_atom(s, i=0):
    """Read one atom starting at s[i]. Returns (value, next_index)."""
    start = i
    while i < len(s) and is_atom_char(s[i]):
        i += 1
    if i == start:
        if i >= len(s):
            raise ParseError(i, "unexpected end of input, expected atom")
        raise ParseError(i, f"invalid character {s[i]!r}")
    return to_value(s[start:i]), i


def expect_end(s, i):
    """After a complete expression only whitespace may remain."""
    i = skip_ws(s, i)
    if i < len(s):
        what = "unexpected ')'" if s[i] == ")" else f"unexpected character {s[i]!r}"
        raise ParseError(i, f"{what} after expression")


# --- Part 2 ---------------------------------------------------------------
def parse_flat_list(s):
    """Parse "(a b 12)": one level only, no list inside a list."""
    i = skip_ws(s, 0)
    if i >= len(s):
        raise ParseError(i, "empty input, expected '('")
    if s[i] != "(":
        raise ParseError(i, f"expected '(' but found {s[i]!r}")
    i += 1
    items = []
    while True:
        i = skip_ws(s, i)
        if i >= len(s):
            raise ParseError(i, "unexpected end of input, missing ')'")
        c = s[i]
        if c == ")":
            i += 1
            break
        if c == "(":
            raise ParseError(i, "nested list not allowed here")
        if not is_atom_char(c):
            raise ParseError(i, f"invalid character {c!r}")   # stop at first bad char
        atom, i = parse_atom(s, i)
        items.append(atom)
    expect_end(s, i)
    return items


# --- Part 3 ---------------------------------------------------------------
def parse_expr(s, i):
    """Parse one expression (atom or list) at s[i]. Returns (node, next_index)."""
    i = skip_ws(s, i)
    if i >= len(s):
        raise ParseError(i, "unexpected end of input")
    c = s[i]
    if c == ")":
        raise ParseError(i, "unexpected ')'")
    if c != "(":
        return parse_atom(s, i)                 # raises on an invalid char
    i += 1
    items = []
    while True:
        i = skip_ws(s, i)
        if i >= len(s):
            raise ParseError(i, "unexpected end of input, missing ')'")
        if s[i] == ")":
            return items, i + 1
        node, i = parse_expr(s, i)              # recursion handles nesting
        items.append(node)


def parse(s):
    """Parse a whole string as exactly one expression."""
    node, i = parse_expr(s, 0)
    expect_end(s, i)
    return node


def parse_iterative(s):
    """Same result with an explicit stack: no recursion limit on deep nesting.
    Talking point if asked "what about 100k nested parens?"."""
    stack, root, have_root, i = [], None, False, 0
    while True:
        i = skip_ws(s, i)
        if i >= len(s):
            break
        c = s[i]
        if have_root:
            what = "unexpected ')'" if c == ")" else f"unexpected character {c!r}"
            raise ParseError(i, f"{what} after expression")
        if c == "(":
            stack.append([])
            i += 1
            continue
        if c == ")":
            if not stack:
                raise ParseError(i, "unexpected ')'")
            node, i = stack.pop(), i + 1
        else:
            node, i = parse_atom(s, i)
        if stack:
            stack[-1].append(node)
        else:
            root, have_root = node, True
    if stack:
        raise ParseError(i, "unexpected end of input, missing ')'")
    if not have_root:
        raise ParseError(i, "unexpected end of input")
    return root


# --- Possible extension: evaluate the parsed tree ---------------------------
def evaluate(node, env=None):
    env = env or {}
    if isinstance(node, (int, float)):
        return node
    if isinstance(node, str):
        return env[node]
    op, *args = node
    if op == "let":                              # (let x 2 (+ x 1))
        name, val, body = args
        return evaluate(body, {**env, name: evaluate(val, env)})
    vals = [evaluate(a, env) for a in args]
    if op == "+":
        return sum(vals)
    if op == "*":
        out = 1
        for v in vals:
            out *= v
        return out
    if op == "-":
        return -vals[0] if len(vals) == 1 else vals[0] - sum(vals[1:])
    raise ValueError(f"unknown op {op}")


# ---------------------------------------------------------------------------
# 8. Download a file in parallel chunks (reported Baseten problem)
#    Ask first: is the size known, does the server support Range, how big,
#    memory or disk, how many connections, what to do when a chunk fails.
#    Plan: HEAD -> size + Accept-Ranges; split into byte ranges; fetch ranges
#    in a thread pool; each worker writes at its own offset (os.pwrite, no
#    shared file position, no lock); retry a failed chunk; verify chunk
#    length and total size; write to a temp file and rename at the end.
#    Follow-ups: no Range support -> single stream; resume (keep a done-set);
#    checksum; adaptive chunk size; a 429/503 from the server -> back off.
# ---------------------------------------------------------------------------
import os
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed


def split_ranges(size, chunk_size):
    """[(start, end_inclusive), ...] covering 0..size-1."""
    return [(start, min(start + chunk_size, size) - 1)
            for start in range(0, size, chunk_size)]


def http_head(url, timeout=10):
    req = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        size = r.headers.get("Content-Length")
        return (int(size) if size else None,
                r.headers.get("Accept-Ranges", "").lower() == "bytes")


def http_fetch_range(url, start, end, timeout=10):
    req = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end}"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        if r.status != 206:                     # 200 = server ignored Range
            raise IOError(f"expected 206, got {r.status}")
        return r.read()


def download(url, dest, chunk_size=1 << 20, workers=8, max_retries=3,
             head=http_head, fetch_range=http_fetch_range):
    size, ranged = head(url)
    tmp = dest + ".part"
    if not size or not ranged:                  # fallback: one plain stream
        with urllib.request.urlopen(url) as r, open(tmp, "wb") as f:
            while block := r.read(1 << 16):
                f.write(block)
        os.replace(tmp, dest)
        return os.path.getsize(dest)

    def fetch_one(start, end):
        want, last = end - start + 1, None
        for attempt in range(max_retries + 1):
            try:
                data = fetch_range(url, start, end)
                if len(data) != want:
                    raise IOError(f"short read {len(data)}/{want}")
                os.pwrite(fd, data, start)      # positional write, thread-safe
                return want
            except (OSError, ValueError) as e:  # URLError/timeout are OSError
                last = e
                time.sleep(0.01 * 2 ** attempt)
        raise IOError(f"chunk {start}-{end} failed: {last!r}")

    fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_TRUNC)
    try:
        os.ftruncate(fd, size)                  # preallocate
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(fetch_one, s, e)
                       for s, e in split_ranges(size, chunk_size)]
            done = 0
            try:
                for fut in as_completed(futures):
                    done += fut.result()        # re-raises a chunk failure
            except Exception:
                for f in futures:
                    f.cancel()                  # drop chunks not started yet
                raise
        if done != size:
            raise IOError(f"size mismatch {done}/{size}")
    except Exception:
        os.close(fd)
        os.remove(tmp)                          # never leave a corrupt file
        raise
    os.close(fd)
    os.replace(tmp, dest)                       # atomic publish
    return size


# ---------------------------------------------------------------------------
# 9. Run blocking API calls in parallel (reported Baseten problem)
#    Blocking I/O releases the GIL, so threads give real concurrency here.
#    Contract: results come back in input order; one failure does not lose
#    the others; concurrency is capped.
#    Follow-ups: per-call timeout (a thread cannot be killed - the timeout
#    stops waiting, the call still finishes in the background, so put the
#    timeout inside the client too); retries; rate limit; CPU-bound work
#    needs processes; the same thing from async code (asyncio.to_thread).
# ---------------------------------------------------------------------------
def run_parallel(fn, inputs, max_workers=8, timeout=None, max_retries=0):
    """Returns [{"ok": True, "value": ...} | {"ok": False, "error": ...}]."""
    def attempt(x):
        for i in range(max_retries + 1):
            try:
                return fn(x)
            except Exception:
                if i == max_retries:
                    raise
                time.sleep(0.01 * 2 ** i)

    results = [None] * len(inputs)
    pool = ThreadPoolExecutor(max_workers=max_workers)
    futures = [pool.submit(attempt, x) for x in inputs]
    deadline = None if timeout is None else time.monotonic() + timeout
    for i, fut in enumerate(futures):           # index keeps input order
        try:
            left = None if deadline is None else max(0, deadline - time.monotonic())
            results[i] = {"ok": True, "value": fut.result(timeout=left)}
        except Exception as e:                  # includes TimeoutError
            results[i] = {"ok": False, "error": repr(e)}
    pool.shutdown(wait=False, cancel_futures=True)
    return results


async def run_parallel_async(fn, inputs, limit=8):
    """Same idea when the caller is already async."""
    sem = asyncio.Semaphore(limit)

    async def one(x):
        async with sem:
            return await asyncio.to_thread(fn, x)

    return await asyncio.gather(*(one(x) for x in inputs), return_exceptions=True)


# ---------------------------------------------------------------------------
# 10. "File hash table" (reported Baseten problem; the wording is ambiguous,
#     so ask which one they mean. Both readings are below.)
#
#  10a. Hash table of files: map content hash -> paths, to find duplicates.
#       Hash in fixed-size blocks so a large file never sits in memory.
#       Group by size first: a file with a unique size cannot be a duplicate,
#       so it is never read. Follow-ups: unreadable file, symlinks, hashing in
#       parallel (problem 9), partial hash of the first block as a prefilter.
# ---------------------------------------------------------------------------
import hashlib


def file_hash(path, block=1 << 16):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(block):
            h.update(chunk)
    return h.hexdigest()


def find_duplicates(root):
    """Returns ({hash: [paths]} for groups of 2+, [(path, error)])."""
    by_size, errors = defaultdict(list), []
    for dirpath, _, names in os.walk(root):
        for name in names:
            path = os.path.join(dirpath, name)
            try:
                if not os.path.islink(path):
                    by_size[os.path.getsize(path)].append(path)
            except OSError as e:
                errors.append((path, repr(e)))
    by_hash = defaultdict(list)
    for paths in by_size.values():
        if len(paths) < 2:
            continue                            # unique size: skip the read
        for path in paths:
            try:
                by_hash[file_hash(path)].append(path)
            except OSError as e:
                errors.append((path, repr(e)))
    return {h: sorted(p) for h, p in by_hash.items() if len(p) > 1}, errors


# ---------------------------------------------------------------------------
#  10b. Hash table stored in a file: a persistent key-value store.
#       Append-only log + in-memory index {key: offset of latest record}.
#       put = append one JSON line; get = seek to the offset; delete = append
#       a tombstone; open = replay the log to rebuild the index.
#       Follow-ups: crash mid-write (a torn last line is skipped on replay),
#       fsync for durability, compaction when the log grows, concurrent
#       writers (single writer + lock), binary record format with a checksum.
# ---------------------------------------------------------------------------
class FileKV:
    def __init__(self, path):
        self.path, self.index = path, {}
        open(path, "ab").close()                # create if missing
        with open(path, "rb") as f:
            offset = 0
            for line in f:                      # replay
                try:
                    rec = json.loads(line)
                    if rec.get("deleted"):
                        self.index.pop(rec["k"], None)
                    else:
                        self.index[rec["k"]] = offset
                except (ValueError, KeyError):
                    pass                        # torn/corrupt record: skip
                offset += len(line)
        self.f = open(path, "r+b")

    def _append(self, rec):
        self.f.seek(0, os.SEEK_END)
        offset = self.f.tell()
        self.f.write(json.dumps(rec).encode() + b"\n")
        self.f.flush()                          # + os.fsync(fd) for durability
        return offset

    def put(self, key, value):
        self.index[key] = self._append({"k": key, "v": value})

    def get(self, key, default=None):
        if key not in self.index:
            return default
        self.f.seek(self.index[key])
        return json.loads(self.f.readline())["v"]

    def delete(self, key):
        if key in self.index:
            self._append({"k": key, "deleted": True})
            del self.index[key]

    def compact(self):
        """Rewrite only live records, then swap files atomically."""
        tmp = self.path + ".compact"
        live = {k: self.get(k) for k in self.index}
        with open(tmp, "wb") as out:
            for k, v in live.items():
                out.write(json.dumps({"k": k, "v": v}).encode() + b"\n")
        self.f.close()
        os.replace(tmp, self.path)
        self.__init__(self.path)

    def close(self):
        self.f.close()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
async def _tests():
    # 1
    peak, cur, flaky = defaultdict(int), defaultdict(int), {"n": 0}

    async def call(model, payload):
        cur[model] += 1
        peak[model] = max(peak[model], cur[model])
        try:
            if payload == "slow":
                await asyncio.sleep(5)
            if payload == "flaky":
                flaky["n"] += 1
                if flaky["n"] < 3:
                    raise ConnectionError("reset")
            if payload == "bad":
                raise ValueError("bad input")
            await asyncio.sleep(0.01)
            return f"{model}:{payload}"
        finally:
            cur[model] -= 1

    reqs = [{"id": i, "model": "a", "payload": "x"} for i in range(10)]
    reqs += [{"id": 10, "model": "b", "payload": "slow"},
             {"id": 11, "model": "c", "payload": "flaky"},
             {"id": 12, "model": "c", "payload": "bad"}]
    t0 = time.monotonic()
    res = await dispatch(reqs, call, {"a": 3, "b": 1}, timeout=0.05)
    assert peak["a"] == 3 and all(res[i]["ok"] for i in range(10))
    assert not res[10]["ok"] and "Timeout" in res[10]["error"]
    assert res[11]["ok"] and not res[12]["ok"] and "bad input" in res[12]["error"]
    assert time.monotonic() - t0 < 1, "slow model must not block the others"

    async def gen():
        for i in range(50):
            yield {"id": i, "model": "a", "payload": "x"}
    assert len(await dispatch_stream(gen(), call, {"a": 4}, max_in_flight=8)) == 50

    # 2
    now = [0.0]
    rl = RateLimiter(rate=2, capacity=4, clock=lambda: now[0])
    assert [rl.allow("k") for _ in range(5)] == [True] * 4 + [False]
    assert rl.allow("other") and abs(rl.retry_after("k") - 0.5) < 1e-9
    now[0] = 1.0
    assert [rl.allow("k") for _ in range(3)] == [True, True, False]

    # 3
    sizes = []

    async def infer(items):
        sizes.append(len(items))
        await asyncio.sleep(0.005)
        return [x * 2 for x in items]

    b = Batcher(infer, max_batch_size=4, max_wait=0.02)
    assert await asyncio.gather(*(b.predict(i) for i in range(10))) == [i * 2 for i in range(10)]
    assert sizes == [4, 4, 2], sizes
    assert await b.predict(7) == 14              # lone request flushes on max_wait

    # 4
    lines = [json.dumps({"model": "m", "latency_ms": i, "status": 200}) for i in range(1, 101)]
    lines += ['{"model": "m", "latency_ms": 5, "status": 503}', "not json", '{"model": "m"}']
    s, bad = summarize(lines)
    assert bad == 2 and s["m"]["count"] == 101 and s["m"]["p50"] in (50, 51) and s["m"]["p95"] == 95
    w = SlidingWindow(10)
    for t in range(30):
        w.add(t, t)
    assert len(w.events) == 10 and w.p95() == 29

    # 5
    raw = b"".join(b'data: {"choices":[{"delta":{"content":"%s"}}]}\n\n' % t
                   for t in (b"Hel", b"lo", b" wor", b"ld")) + b"data: [DONE]\n\n"
    ticks = iter(x * 0.1 for x in range(1000))
    out = parse_sse([raw[i:i + 7] for i in range(0, len(raw), 7)], clock=lambda: next(ticks))
    assert out["text"] == "Hello world" and out["chunks"] == 4 and out["ttft"] > 0

    # 6
    r = Router(["r1", "r2"])
    a, b2, c = r.acquire(), r.acquire(), r.acquire()
    assert {a, b2} == {"r1", "r2"}
    r.release(c)
    assert desired_replicas(25, 10, 1) == 3 and desired_replicas(0, 10, 2) == 0
    assert desired_replicas(5, 10, 3, scale_down_ok=False) == 3

    # 7
    def err(fn, src):
        try:
            fn(src)
        except ParseError as e:
            return e.pos
        raise AssertionError(f"no error for {src!r}")

    # part 1
    assert parse_atom("hello") == ("hello", 5) and parse_atom("42") == (42, 2)
    assert parse_atom("3.5 x") == (3.5, 3) and parse_atom("foo-bar?)", 0) == ("foo-bar?", 8)
    assert err(parse_atom, "") == 0 and err(parse_atom, "#x") == 0
    # part 2
    assert parse_flat_list("(a b c)") == ["a", "b", "c"]
    assert parse_flat_list("  ( add 1  2.5\n)  ") == ["add", 1, 2.5]
    assert parse_flat_list("()") == []
    assert err(parse_flat_list, "(a b # c)") == 5        # first invalid char
    assert err(parse_flat_list, "(a $b @c)") == 3        # stops at the first one
    assert err(parse_flat_list, "(a b") == 4             # missing )
    assert err(parse_flat_list, "a b)") == 0             # missing (
    assert err(parse_flat_list, "(a (b))") == 3          # nested not allowed
    assert err(parse_flat_list, "(a) b") == 4            # trailing text
    assert err(parse_flat_list, "(a))") == 3             # extra )
    assert err(parse_flat_list, "") == 0 and err(parse_flat_list, "   ") == 3
    # part 3, both implementations
    for p in (parse, parse_iterative):
        assert p("(+ 1 (* 2 3))") == ["+", 1, ["*", 2, 3]]
        assert p("(a (b (c d)) () e)") == ["a", ["b", ["c", "d"]], [], "e"]
        assert p("((()))") == [[[]]] and p(" atom ") == "atom" and p("(a(b)c)") == ["a", ["b"], "c"]
        assert err(p, "(a (b c)") == 8                   # unbalanced: missing )
        assert err(p, "(a b))") == 5                     # unbalanced: extra )
        assert err(p, ")") == 0 and err(p, "") == 0
        assert err(p, "(a (b % c))") == 6                # invalid char, nested
        assert err(p, "%") == 0 and err(p, "(a) (b)") == 4 and err(p, "a b") == 2
    deep = "(" * 50000 + ")" * 50000                     # recursion would overflow
    node, depth = parse_iterative(deep), 0
    while node:
        node, depth = node[0], depth + 1
    assert depth == 49999
    assert evaluate(parse("(let x 2 (+ x (* x 3) (- 10 4)))")) == 14
    # 8: real HTTP against a local Range-capable server
    import tempfile
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    blob = bytes(random.getrandbits(8) for _ in range(250_000))
    state = {"fail_once": True, "ranges": True, "hits": 0}

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(blob)))
            if state["ranges"]:
                self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            rng = self.headers.get("Range")
            if not rng:
                self.send_response(200)
                self.send_header("Content-Length", str(len(blob)))
                self.end_headers()
                self.wfile.write(blob)
                return
            state["hits"] += 1
            a, b_ = (int(x) for x in rng.split("=")[1].split("-"))
            if a == 65536 and state["fail_once"]:      # one flaky chunk
                state["fail_once"] = False
                self.send_response(503)
                self.end_headers()
                return
            body = blob[a:b_ + 1]
            self.send_response(206)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}/f"
    with tempfile.TemporaryDirectory() as d:
        dest = os.path.join(d, "out.bin")
        assert split_ranges(10, 4) == [(0, 3), (4, 7), (8, 9)] and split_ranges(0, 4) == []
        assert download(url, dest, chunk_size=65536, workers=4) == len(blob)
        assert open(dest, "rb").read() == blob and state["hits"] == 5   # 4 chunks + 1 retry
        state["ranges"] = False                                         # fallback path
        assert download(url, dest) == len(blob) and open(dest, "rb").read() == blob

        def always_fail(u, s, e):
            raise IOError("boom")
        try:
            download(url, dest + "2", head=lambda u: (100, True), fetch_range=always_fail,
                     max_retries=1)
            raise AssertionError("expected failure")
        except IOError:
            assert not os.path.exists(dest + "2") and not os.path.exists(dest + "2.part")

        # 10a
        for name, data in (("a.txt", b"same"), ("b.txt", b"same"), ("c.txt", b"diff"),
                           ("d.txt", b"unique-size")):
            open(os.path.join(d, name), "wb").write(data)
        os.mkdir(os.path.join(d, "sub"))
        open(os.path.join(d, "sub", "e.txt"), "wb").write(b"same")
        os.remove(dest)
        dups, errs = find_duplicates(d)
        assert not errs and len(dups) == 1
        assert [os.path.basename(x) for x in next(iter(dups.values()))] == ["a.txt", "b.txt", "e.txt"]

        # 10b
        kv_path = os.path.join(d, "kv.log")
        kv = FileKV(kv_path)
        kv.put("a", 1); kv.put("b", {"x": [1, 2]}); kv.put("a", 2); kv.delete("b")
        assert kv.get("a") == 2 and kv.get("b") is None and kv.get("zz", "dflt") == "dflt"
        kv.close()
        with open(kv_path, "ab") as f:
            f.write(b'{"k": "torn", "v"')                # crash mid-write
        kv = FileKV(kv_path)                             # reopen: replay
        assert kv.get("a") == 2 and kv.get("b") is None and kv.get("torn") is None
        before = os.path.getsize(kv_path)
        kv.compact()
        assert kv.get("a") == 2 and os.path.getsize(kv_path) < before
        kv.put("c", 3)
        assert kv.get("c") == 3
        kv.close()
    srv.shutdown()

    # 9
    def slow_api(x):
        time.sleep(0.05)
        if x == 3:
            raise ValueError("bad 3")
        return x * 10

    t0 = time.monotonic()
    out = run_parallel(slow_api, list(range(8)), max_workers=8)
    assert time.monotonic() - t0 < 0.3, "should run in parallel, not 8 x 50 ms"
    assert [r.get("value") for r in out] == [0, 10, 20, None, 40, 50, 60, 70]
    assert not out[3]["ok"] and "bad 3" in out[3]["error"]
    out = run_parallel(lambda x: time.sleep(x) or x, [0.01, 0.5], timeout=0.1)
    assert out[0]["ok"] and not out[1]["ok"] and "Timeout" in out[1]["error"]
    calls = {"n": 0}

    def flaky_api(x):
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("reset")
        return x
    assert run_parallel(flaky_api, [7], max_retries=3) == [{"ok": True, "value": 7}]
    res = await run_parallel_async(slow_api, [1, 3])
    assert res[0] == 10 and isinstance(res[1], ValueError)
    print("all tests passed")


if __name__ == "__main__":
    asyncio.run(_tests())
