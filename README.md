# job-hunt

Tracks the job search as one project: preparation, per-company notes, interview logs, and retrospectives.
Application status (applied / stage / outcome) lives in a separate repo — see [applications.md](applications.md).

## Layout

| Path | What goes here |
|---|---|
| `priorities.md` | What I'm optimizing for (title / direction / comp / location), ranked. Decide before applying. |
| `applications.md` | Pointer to the application-tracking repo. |
| `prep/` | One file per interview type: checklist, question bank, weak spots. |
| `stories/` | Behavioral story bank (STAR), reusable across companies. |
| `companies/` | One file per company: JD match, team research, rounds, questions seen. |
| `interviews/` | One file per interview, written the same day. |
| `retro/` | Weekly retros and the final retrospective. |
| `resources.md` | Question sites, courses, blogs. |

## Prep areas

| # | Round | File |
|---|---|---|
| 1 | HR call | [prep/01-hr-call.md](prep/01-hr-call.md) |
| 2 | HM call | [prep/02-hm-call.md](prep/02-hm-call.md) |
| 3 | ML coding | [prep/03-ml-coding.md](prep/03-ml-coding.md) |
| 4 | LeetCode | [prep/04-leetcode.md](prep/04-leetcode.md) |
| 5 | LLM/ML knowledge | [prep/05-llm-ml-knowledge.md](prep/05-llm-ml-knowledge.md) |
| 6 | Research / project talk | [prep/06-research-talk.md](prep/06-research-talk.md) |
| 7 | Behavioral | [prep/07-behavioral.md](prep/07-behavioral.md) |
| 8 | ML system design | [prep/08-ml-system-design.md](prep/08-ml-system-design.md) |

## Workflow

```bash
./scripts/new.sh company   acme                 # companies/acme.md
./scripts/new.sh interview acme hm-call         # interviews/2026-12-14-acme-hm-call.md
./scripts/new.sh story     vllm-gpu-packing     # stories/vllm-gpu-packing.md
./scripts/new.sh retro                          # retro/weekly/2026-W50.md
```

1. New company in the pipeline → create its company file, fill in JD match.
2. Before each round → open the matching `prep/` file and the company file.
3. Same day after each round → write the interview log. Questions go into the log first.
4. Sunday → weekly retro. Move recurring questions and weak spots from the logs into `prep/`.
