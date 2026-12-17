# John Deere — technical phone screen — 2026-12-16

- **Round type:** system-design (two questions, no coding)
- **Interviewer:** Victor Ng
- **Duration:** 60 min, Teams
- **Self-rating (1-5):** 
- **Result:** pending

## Questions asked

1. Design the pipeline from a field failure to a new model deployment. Focus: how to split data across train / val / test.
2. Design a scheduler that assigns a GPU node pool to users. Focus: a request needs four nodes but only three are available; and a node fails during training.

## Reference answers (written after)

**Split:** group by field / drive / machine-day so near-duplicate frames never cross splits; stratify groups by condition (crop, lighting, weather, season) so every split covers everything; assign by hash of group id so it is deterministic; frozen, versioned test set; an extra held-out region for true generalisation; assert no group id in two splits; report per-slice metrics.

**Scheduler:** queue + all-or-nothing (gang) placement. Four needed, three free: (a) reserve and backfill small jobs that finish before the shadow time, which comes from running jobs' time limits and is recomputed when a job ends; (b) preempt a lower-priority job, which checkpoints and requeues; (c) elastic job starts on three and resumes on four from a checkpoint. Node failure: heartbeat, mark node bad, job requeues near the front and resumes from checkpoint, cap retries. Fairness: per-team quotas and priority ageing.

## What went well

- 

## What went badly

- 

## What the interviewer seemed to be looking for

- 
