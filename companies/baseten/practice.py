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
    print("all tests passed")


if __name__ == "__main__":
    asyncio.run(_tests())
