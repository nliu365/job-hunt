# John Deere — Senior MLOps Engineer (req 123779)

Intelligent Solutions Group, Santa Clara. Onsite role. ML infrastructure for the perception and autonomy stack.

## Schedule

| When (PT) | Round | Who | Where |
|---|---|---|---|
| Fri Dec 4, 9:00 | Phone screen (done) | Andrew Stein, hiring manager | Teams |
| **Wed Dec 16, 1:30–2:30** | **Technical phone screen** | **Victor Ng** | Teams, link in Andrew's Dec 9 email "Interview: Ning Liu for Senior MLOps Engineer with John Deere" |
| Thu Dec 17, 9:30–10:30 | Technical panel | Kellen O'Connor, Noah Huber-Feely, Pranav Deshmane | Teams |
| Thu Dec 17, 3:00–4:00 | Behavioral panel | Andrew Stein, Nick Xydes, Samir Chowdhury | Teams |

Room: LiquidSpace reservation at Mission Branch Library, Dec 16 from 1:30 pm. The room starts at the same minute as the interview — get there early and join Teams from the lobby if the room is not free yet.

John Deere's scheduling email says they use behavioral interviewing and want answers in STAR format. That applies mainly to Thursday, but use it today for any "tell me about a time" question.

## What today's round probably is

The email only says "Technical Phone Screen" with one engineer, and no coding link was sent. Two plausible shapes, prepare both:

1. Technical conversation: resume deep-dive plus MLOps questions against the job description.
2. Some live coding: public reports for John Deere screens describe easy-to-medium problems (strings, sorting, SQL join + top-N, valid JSON), not hard algorithms.

Ask Victor in the first minute: "Is this mostly discussion, or should I share an editor?" Have an editor open with autocomplete assistants off.

## The job in one paragraph

Build and run the infrastructure that moves data from collection on machines through curation, training, evaluation, deployment and monitoring, for perception/autonomy models. Tools so engineers can understand model behaviour, compare experiments and track quality. Release automation and validation. Standards for data management, experiment tracking, model lifecycle. Preferred: models on compute-limited edge devices, workflow orchestration, robotics/perception background.

## My evidence against the job description

| They want | What I say |
|---|---|
| Pipelines from data collection to deployment | Django Robotics: built the robot-training infra end to end (Isaac Sim data generation, training on 8x A100, policy rollout to robots). Apple: Spark job joining an Iceberg probe table with map address points to produce a training signal. |
| Perception / real-world ML | Apple: detector-polygon model, built the batched/grouped inference path. Django: manipulation policies on a humanoid. |
| Edge / compute-limited deployment | Django: policies had to run on the robot. Say plainly what I did and did not do on the edge side (quantisation, TensorRT, on-device runtime) — do not overclaim. |
| Model serving, GPU efficiency | Roche: vLLM on EKS, more models per GPU. Open-source contributions to vLLM, SGLang, PyTorch. |
| Training / fine-tuning workflows | Roche: Llama 3.1 8B fine-tuning on SageMaker. AWS ML Specialty. |
| Tools that make engineers faster | Roche multi-tenant GenAI platform used by other teams; tech lead from design to on-call. |
| Reliability, observability, release process | 10 years of backend platforms (auth/authz at Roche), CI/CD, on-call. OTLP, Linux perf, cgroups hands-on. |
| Standards, cross-team work | Hired 5 and managed 20 at Django; led the NAVIFY auth platform across teams. |

**Intro (60–90 s):** 13 years in engineering. Ten years building backend platforms, the last three on ML infrastructure. At Roche I led an LLM product end to end and ran model serving on Kubernetes. As CTO of a robotics startup I built the training and deployment pipeline for robot policies and the team around it. At Apple I work on data pipelines and inference speed for a perception-style model. This role is the combination I want: ML infrastructure for machines that operate in the physical world.

**Likely probes and honest answers**

- Why leave Apple after six months? Have a one-sentence, forward-looking answer ready.
- Why John Deere? Autonomy with real constraints (edge compute, dust, connectivity), a shipped product, and the infrastructure problem is the hard part.
- Apple pipeline impact? The model team has not retrained on the new signal yet, so impact is not measured. Say that directly, then say how I would measure it.
- Onsite in Santa Clara: confirm it works.

## Technical questions to rehearse aloud

**Design the pipeline from a tractor to a deployed model.**
Machines record sensor data with triggers (disengagements, low-confidence detections, operator stops) because uploading everything is not possible over field connectivity. Upload when on Wi-Fi/depot. Ingest to object storage with a metadata catalog (machine, field, crop, time, weather, software version). Curate: dedupe, filter, mine hard examples, send to labeling, QA the labels. Versioned datasets with splits by field/drive to avoid leakage. Training jobs on GPU cluster from pinned code + data + config. Evaluation on fixed benchmark sets plus slices (night, dust, crop type). Registry with lineage. Convert and optimise for the edge target, validate on hardware, staged rollout, monitor, feed failures back into curation.

**How do you make training reproducible?**
Pin four things per run: code commit, container image, dataset version, config and seed. Log them with the run. Immutable dataset snapshots. Store the resolved config, not just overrides. Accept that GPU nondeterminism gives small variance and report metrics with that in mind.

**Experiment tracking and model registry — what do you require?**
Every run logs params, metrics, artifacts, data version and git SHA. Registry entries link back to the run and forward to deployments. Promotion stages gated by evaluation, not by hand. Tools: MLflow or Weights & Biases; ask what they use.

**Dataset versioning at this scale.**
Do not copy images. Version manifests (lists of object URIs + labels + hashes) in a table format or DVC/lakeFS-style system. Content hashes for dedupe. Labels versioned separately from raw data because they get corrected.

**How do you evaluate a perception model before release?**
Fixed regression sets that never enter training. Slice metrics, not one number: per class, per condition. For safety-relevant classes (people, obstacles) recall at a fixed false-positive rate matters more than mAP. Compare against the current production model on the same data. Replay/simulation on recorded drives. Gate the release on no-regression rules per slice.

**Deploying to an edge device.**
Export (ONNX), optimise for the target (TensorRT on NVIDIA hardware), quantise FP16/INT8 with a calibration set, re-measure accuracy after every conversion step because conversion can change results. Measure latency and memory on the real device, not a workstation. Package model + pre/post-processing together with a version. OTA rollout in stages with rollback. Keep the previous model on the device.

**Monitoring models on machines with poor connectivity.**
Compute lightweight stats on-device: confidence histograms, detection counts, input image quality, latency, resource use. Upload summaries, and sample raw data on triggers. Detect drift by comparing distributions per region/crop/season against the training set. Operator interventions are the strongest signal.

**Workflow orchestration.**
Airflow/Argo/Kubeflow/Flyte-style DAGs: idempotent steps, retries, caching of completed steps, backfills, clear ownership of failures. Separate orchestration from compute.

**A training job is slow or GPUs sit idle. What do you check?**
GPU utilisation first. If low: data loading (workers, decode cost, small files on network storage, no caching), CPU bottleneck in augmentation, batch size too small. Then mixed precision, I/O format (shards), distributed training efficiency. Profile before changing anything.

**CI/CD for ML.**
Code CI as usual, plus: data validation, a small smoke-training run, evaluation gates, model packaging, hardware-in-the-loop tests for the edge build, staged rollout. Model, data and code each versioned.

**Cloud vs on-prem GPU.** Public talks from the Blue River side describe an on-prem training cluster. Ask what the split is today instead of assuming.

## If there is coding

`practice.py` in this folder, tests pass. Part A is the reported easy/medium style (valid words in a sentence, largest number, brackets/JSON, top-k and its SQL, merge intervals). Part B is MLOps-flavoured (leak-free deterministic split, IoU and precision/recall, pipeline DAG ordering, dataset manifest validation).

Restate the problem, ask what "valid" means, write the simple version, run an example, then edge cases.

## Questions for Victor

- What does the path from a recorded field event to a retrained model look like today, and where is it slowest?
- What is the edge compute target and how are models validated on it before release?
- How are datasets and experiments tracked now? What is built in-house and what is off the shelf?
- How is training compute split between on-prem and cloud?
- What would you want this hire to fix in the first three months?

## Before 1:30

- 15 min: say the intro and the pipeline answer aloud.
- 20 min: skim the Q&A above; mark the two weakest and rehearse those.
- 20 min: Part A of `practice.py` from scratch.
- Test Teams audio/video on the laptop; charger; arrive at the library by 1:10.

## After

`./scripts/new.sh interview john-deere technical-screen` and write it up before Thursday's panels. Whatever Victor asks is the best guide to Thursday 9:30.
