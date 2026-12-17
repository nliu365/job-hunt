# John Deere — behavioral panel — Thu Dec 17, 3:00–4:00 pm PT

Panel: Andrew Stein (hiring manager, did the Dec 4 phone screen), Nick Xydes, Samir Chowdhury. Teams link is in Andrew's Dec 9 email.

John Deere states they use behavioral interviewing and want every answer in STAR form: Situation/Task, Action, Result.

## How to answer

- Situation + Task: two sentences. Action: most of the time, and say "I", not "we". Result: a number or a concrete outcome, then one line on what you learned.
- About two minutes per answer. Stop and let them follow up.
- One story per question. If a story was already used, say "a different example" and pick another.
- With three people, answer the asker, then glance at the others.
- If you need a moment, say "let me pick the best example" and take five seconds.

## Story bank

Fill the blanks with real numbers before 3:00. Do not invent any.

| # | Story | Use for |
|---|---|---|
| 1 | Roche RAG chatbot: tech lead from idea to on-call, used internally and by external customers | Ownership, ambiguity, customer focus, delivering end to end |
| 2 | Roche LLM serving: vLLM on EKS, more models per GPU | Technical decision and tradeoff, initiative, cost |
| 3 | Roche NAVIFY auth platform: tech lead across tenant, role, app-registry and auth services | Cross-team work, reliability, long-term ownership, standards |
| 4 | Django Robotics: hired 5, managed 20, built the training infra on 8x A100 | Leadership, hiring, mentoring, building from nothing, prioritising |
| 5 | Apple: Spark arrival-signal job built with a coworker; batched polygon inference path | Collaboration, influence without authority, honest about results |
| 6 | Open source: contributions to vLLM, SGLang, PyTorch | Learning fast, taking review feedback, initiative |

### STAR skeletons

**1. RAG chatbot (ownership)**
- S/T: teams could not find answers across Confluence, Jira and Slack; I proposed and led a chatbot, later opened to external customers.
- A: chose the architecture; built retrieval and the serving path; set up evaluation; ran on-call. Decision to highlight: ______
- R: users ______; adoption ______; answer quality or latency ______.
- Learned: ______

**2. vLLM on EKS (technical decision)**
- S/T: GPU cost / capacity limited how many models we could serve.
- A: evaluated options, chose vLLM on EKS, packed more models per GPU. The tradeoff I accepted: ______
- R: models per GPU from ___ to ___; cost or latency ______.

**3. NAVIFY auth (cross-team, reliability)**
- S/T: platform used by many product teams; a change or incident affecting them: ______
- A: how I aligned the teams, sequenced the rollout, protected existing users.
- R: ______

**4. Django Robotics (leadership)**
- S/T: new humanoid product line with no team and no training infrastructure.
- A: hired 5, organised 20, built the simulation-to-training-to-robot pipeline, set priorities with limited GPUs.
- R: ______ (first policy on the robot, timeline, demo).
- Learned: ______

**5. Apple (collaboration, influence)**
- S/T: the access-point model lacked an arrival signal; a coworker and I built the Spark job joining probe data with map address points.
- A: how we split the work, how I validated the output, how I am working with the ML team to get it used.
- R: pipeline is running; model impact is not measured yet because the model has not been retrained on it. Say this directly, then how I plan to measure it.

**6. Open source (learning, feedback)**
- S/T: wanted to fix / add ______ in vLLM or SGLang.
- A: read the code path, wrote the change, responded to maintainer review.
- R: merged PR(s): ______

## Likely questions and which story

| Question | Story |
|---|---|
| Tell me about a project you owned end to end | 1 |
| A hard technical decision and its tradeoffs | 2 |
| A time you disagreed with a colleague or manager | 4 or 3 |
| A time you failed or made a mistake | Pick one now: ______ |
| Working with unclear requirements | 1 or 4 |
| Influencing people who do not report to you | 5 or 3 |
| A production incident | 1 (on-call) or 3 |
| Improving a process or developer workflow | 3 or 2 |
| Mentoring or growing someone | 4 |
| Competing priorities under a deadline | 4 |
| Feedback you received and what you changed | 6 or 4 |
| Working across disciplines (ML, robotics, systems) | 4 or 5 |

The failure story is the one people skip preparing. Choose a real one, own it, and spend most of the answer on what you changed afterwards.

## Questions that need a ready answer

- **Why are you leaving Apple after six months?** One or two sentences, about what you are moving toward. No criticism of Apple.
- **Why did you leave Django Robotics?** The CEO wanted a multi-year commitment in China; your family is in the US. Short and factual.
- **Why John Deere / why this role?** ML infrastructure for machines working in the physical world; a shipped autonomy product; the infrastructure is the hard part. Tie to the robotics work.
- **The role is onsite in Santa Clara.** Confirm it works for you.
- **You have managed 20 people. Are you fine as an individual contributor?** Have a clear yes and why.
- **Compensation**, if raised: the posted range is $124,584–$186,864. Decide your answer before the call.

## Questions to ask them

- Andrew: what would success look like for this hire at six months?
- How do the MLOps, perception and robotics teams divide ownership today?
- What is the hardest part of working between Santa Clara and the rest of John Deere?
- What do people who do well on this team have in common?
- What are the next steps and timeline?

## Until 3:00

| Time | Do |
|---|---|
| 20 min | Fill the blanks in stories 1, 2 and 4, with numbers |
| 15 min | Choose and outline the failure story and the disagreement story |
| 15 min | Say stories 1, 4 and the failure story aloud, timed at two minutes each |
| 10 min | Say the four "ready answer" questions aloud |
| 2:50 | Join Teams, check audio and camera |
