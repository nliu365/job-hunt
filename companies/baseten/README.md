# Baseten — Forward Deployed Engineer

## Logistics

| | |
|---|---|
| When | Mon Dec 14, 2026, 11:00–12:00 PST |
| Round | Technical interview (round 2, after the recruiter call with Priya Chokshi) |
| Interviewer | Jimmy Whitaker, Forward Deployed Engineer (changed from Aaron Meoded in the original invite) |
| Where | Zoom + CoderPad — both links are in Karoline Almeida's updated invite of Dec 7 |
| Rule | No notetakers, transcription tools or recording assistants in the Zoom |
| Recruiting contacts | Priya Chokshi (recruiter), Karoline Almeida (scheduling) |

Other Baseten applications on file: AI Inference Engineer (Nov 2), Software Engineer – Inference Platform (Nov 16). Only the FDE one moved.

## What this round is

Reported format for Baseten technical screens (public interview reports, not confirmed by Baseten):

- A few minutes of background, then 45–50 min on one problem in CoderPad, last 5 min for my questions.
- Practical engineering, not LeetCode. Reported shapes: rate limiter, request queue, data/log parsing, "parse a batch of inference requests, group by model, dispatch with a per-model concurrency limit", a multi-step S-expression parser.
- Follow-ups: fixed input becomes a stream; behaviour at ~200 req/s; malformed input, timeouts, retries, partial downstream failure.
- Python expected.
- FDE hiring is a double bar: the standard engineering bar plus product intuition and interest in working with customers. So how I communicate while coding is being graded.

## How to run the 50 minutes

1. Restate the problem. Ask: input shape and size, sync or async, what to return on failure, ordering guarantees, can I use the stdlib freely.
2. Say the plan in three sentences before typing. Name the data structure.
3. Simplest correct version first. Run it with one example.
4. Add edge cases: empty input, malformed record, duplicate ids, zero limits.
5. Then extend when asked: stream, concurrency, failure handling.
6. Keep talking. When stuck, say what I'm weighing rather than going silent.
7. Leave 2 minutes to state what I'd add for production: metrics, structured errors, tests, config.

Python to have in the fingers: `asyncio.Semaphore`, `asyncio.Queue`, `asyncio.wait_for`, `asyncio.gather(..., return_exceptions=True)`, `create_task`, `collections.defaultdict/deque/Counter`, `heapq`, `dataclasses`, `time.monotonic`, `json.loads` with try/except, generators.

## Practice set

`practice.py` in this folder — 10 problems with tested reference solutions:

| # | Problem | Why it's likely |
|---|---|---|
| 1 | Dispatch requests with per-model concurrency limit, timeout, retry, stream variant | Closest to the reported prompt |
| 2 | Token-bucket rate limiter per API key | Reported |
| 3 | Dynamic batcher (max batch size or max wait) | Core inference-serving pattern |
| 4 | Log parsing → per-model p50/p95/p99, sliding window | "Data parsing" + customer debugging |
| 5 | SSE stream parser → TTFT and tokens/sec | What an FDE does for an LLM customer |
| 6 | Least-loaded router + replica count from in-flight load | Autoscaling follow-ups |
| 8 | Download a file in parallel chunks (Range requests, thread pool, retry, atomic write) | Reported |
| 9 | Run blocking API calls in parallel (thread pool, ordered results, per-call errors, timeout) | Reported |
| 10 | File hash table — two readings: duplicate files by content hash, or a file-backed key-value store | Reported; ask which they mean |
| 7 | Simplified S-expression parser: single pass, no `split()`, three parts (atom, flat list with strict errors, nested) | Reported in a Baseten coding round |

Drill: blank out a solution, re-implement in 20–25 min, out loud. Do 8, 9, 10, 7 first — those four are the ones candidates report.

## Monday morning plan (interview at 11:00)

| Time | What |
|---|---|
| 45 min | Problem 8 from scratch, run it, break it (kill a chunk), fix it |
| 30 min | Problem 9, then 10a |
| 20 min | Read through 7 and 10b; say the error contract and follow-ups aloud |
| 15 min | Intro, "why FDE", questions for Jimmy |
| 10:45 | Open CoderPad, confirm Python runs, close notetaker tools |

You are expected to run and debug in the session: run early, after the first 10 lines, and print intermediate values rather than reasoning in your head.

Things to say for the reported problems:

- Chunked download: threads, because the work is network I/O and the GIL is released. Each worker writes at its own offset. A failed chunk is retried alone. Write to a temp file and rename, so a failure never leaves a half file.
- Blocking calls: thread pool with a cap; keep input order by index; return per-call errors instead of failing the batch; a timeout stops the wait but cannot kill the thread, so the client needs its own timeout.
- File hash table: ask which meaning. Duplicates: group by size, then hash in blocks. Store: append-only log plus in-memory index, replay on open.

## Follow-up answers to have ready

**"Now it's 200 req/s."** Bound everything: in-flight cap, queue length, per-model semaphores. When the queue is full, reject with 429 and Retry-After instead of growing memory. Measure queue wait separately from model time.

**"One model is slow."** Per-model limits and per-request timeouts so it cannot hold the shared pool. Circuit-break after repeated failures.

**"What do you retry?"** Timeouts, connection resets, 429/503 — with exponential backoff and jitter, capped attempts. Never retry 4xx validation errors. Retries need idempotency or a request id.

**"Debug a high-latency LLM deployment."** Split the latency first: queue wait, TTFT, tokens/sec, network. Then: is it all requests or the tail; did traffic, prompt length or output length change; replica count and cold starts; GPU utilisation and batch size; KV-cache/prefix-cache hit rate; a noisy long request blocking a batch. Fixes by cause: autoscaling target and min replicas, batching window, quantisation or a faster engine, routing by prefix, max_tokens limits.

**"Throughput vs latency."** Bigger batches raise tokens/sec per GPU and raise TTFT and tail latency. Pick the batch window from the latency SLO, then scale replicas for throughput.

**"Where does Python stop being enough?"** Orchestration, I/O and glue are fine in asyncio. Hot per-token loops, tokenisation at scale and the model runtime belong in compiled code (vLLM/TensorRT-LLM engines, Rust/C++ clients). CPU-bound preprocessing needs processes or native code because of the GIL.

## My material that maps to this job

| Baseten cares about | My evidence |
|---|---|
| LLM serving performance | vLLM on EKS at Roche, more models per GPU; open-source contributions to vLLM, SGLang, PyTorch |
| Customer-facing delivery | RAG chatbot used by internal teams and external customers; tech lead from idea to on-call |
| Fine-tuning | Llama 3.1 8B on SageMaker |
| Multi-tenant platform in a regulated setting | Roche GenAI platform; NAVIFY auth/authz (tenants, roles, OIDC) |
| Ownership, founder mindset | Co-founder/CTO at Django Robotics: hired 5, managed 20, built training infra on 8x A100 |
| Inference speedup | Batched/grouped polygon inference path at Apple |

**Intro (60–90 s):** 13 years in engineering; ten in backend platforms, the last three in ML infrastructure. At Roche I led an LLM chatbot end to end and ran the serving layer on vLLM and EKS. Then CTO of a robotics startup where I built the GPU training stack and the team. Now inference speedups at Apple. I contribute to vLLM and SGLang. FDE fits because the work I liked most in each job was taking a model from "works in a notebook" to fast and reliable for a real user.

**Why FDE and not platform engineer:** have a real answer — I applied to the inference roles too. Honest version: I want the performance work and the customer contact together; FDE at Baseten sits inside engineering and ships into the product.

## Baseten in five minutes

- Inference platform for production AI. Customers named in the job post: Cursor, Notion, OpenEvidence, Abridge, Clay, Gamma, Writer. Raised a Series F in 2026.
- Truss: open-source model packaging. A `model.py` with a `Model` class (`__init__`, `load`, `predict`) plus `config.yaml` for resources, requirements and secrets; `truss push` deploys it.
- Other product surface to recognise: Chains (multi-step, multi-model pipelines), dedicated deployments with autoscaling and scale-to-zero, Model APIs, training.
- FDE team's stated goal: about 70% of what FDEs build ends up in the product. FDE work spans pre-sales solutioning, deployment, and model performance tuning.
- FDE blog posts to skim: forward deployed engineering overview, Whisper transcription performance, model servers from Docker images, ComfyUI workflows as APIs.

Verify product names on baseten.co before quoting them in the interview.

## Questions to ask Jimmy

- What did your last customer engagement look like week by week?
- How is FDE time split between pre-sales, deployment and performance work?
- Which customer problems keep repeating that the product doesn't solve yet?
- How does FDE work get into the core product — who decides?
- What separates FDEs who do well in the first six months?

## After the interview

Run `./scripts/new.sh interview baseten technical` and fill it in the same day.
