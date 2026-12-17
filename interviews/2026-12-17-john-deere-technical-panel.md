# John Deere — technical panel — 2026-12-17

- **Round type:** system-design (one long question on a shared whiteboard, plus detail questions)
- **Interviewers:** Kellen O'Connor, Noah Huber-Feely, Pranav Deshmane
- **Duration:** 60 min, Teams
- **Self-rating (1-5):** 
- **Result:** pending

## Question asked

We regularly train new versions of a perception model that identifies obstacles and traversable ground for autonomous tractors. Training runs on GPU servers; inference runs onboard Nvidia Jetson Orin AGX devices. Tractors operate across different orchards, lighting, weather, and seasons, and may have intermittent network connectivity. A new model performs better on the research team's internal metrics. Design the system that decides whether this model should be released, deploys it to the fleet, and determines whether it should remain deployed.

Explain:

- What artifacts and evidence you need to reproduce and approve a release.
- How you evaluate model quality and onboard performance before deployment.
- How you roll out a release and recover from a bad one.
- How you detect production regressions when ground truth is limited or delayed.
- If labeled data is needed for your system, what your approach would be given limited budget/time.

Note: Orin GPU behavior may be different from server behavior.

Detail question: how to resolve data imbalance — a lot of data for one feature/condition and very little for another.

## Reference answer (written after)

Frame it as three decisions: release gate, rollout, keep or roll back. The research team's metric is an input, not the decision.

### 1. Artifacts and evidence

- To reproduce: code commit, container image, dataset manifests for train/val/test with label version, resolved config and seed, training run id, weights hash.
- To deploy: exported model (ONNX), the TensorRT engine built for the exact Orin / JetPack / TensorRT version (engines are not portable across versions), INT8 calibration set version, pre- and post-processing code version.
- Evidence: per-slice evaluation report against the production model on the frozen test set; on-device benchmark; server-vs-Orin parity report; replay and shadow results; sign-off record.
- Bundle all of it in one signed release manifest with hashes. A release is that manifest, not a weights file.

### 2. Evaluation before deployment

Model quality (offline):
- Independent frozen test set, not the research team's set. Slices by orchard, lighting, weather, season.
- Safety metric first: obstacle recall (people especially) at a fixed false-positive rate. Then traversable-ground IoU.
- Compare with production on identical data, with confidence intervals. Gate: no regression on any slice, improvement on the target.

Onboard (the note about Orin):
- Evaluate the artifact that ships: the TensorRT engine on a real Orin, not the PyTorch model on a server.
- Parity check on a golden set: server output vs Orin output. FP16/INT8 quantisation, unsupported or differently implemented ops, and resize/NMS differences all change results. Re-run the accuracy gates on Orin outputs.
- Latency p50/p99, memory, GPU load, power and thermal throttling under sustained load with the full autonomy stack running.
- Replay recorded drives through the onboard stack (hardware in the loop).
- Shadow mode on real tractors: new model runs beside production, outputs logged, not in control. Review disagreements.

### 3. Rollout and recovery

- Signed OTA package; resumable download when connected; hash verified on device.
- A/B slots: the previous model stays on the device. Switch only when the machine is idle, never mid-job.
- Stages: internal test machines, then a small canary spread across orchards and conditions, then progressive.
- Intermittent connectivity means a mixed fleet for a long time. Each tractor reports its model and software version at check-in; the fleet registry knows who runs what; model and stack versions must be compatible in any mix.
- Recovery: local automatic rollback on failed health checks (latency, crash, watchdog) with no network needed; a remote rollback flag read at next check-in; rollout halts automatically when canary metrics breach thresholds.

### 4. Detecting regressions with limited or delayed ground truth

- Proxy signals: operator interventions and remote stops, false-stop rate per hour, time to complete a job.
- Output statistics: confidence histograms, detections per class per hour, fraction of ground marked traversable, frame-to-frame flicker.
- Disagreement: new vs shadow production model; perception vs geometry from stereo or LiDAR.
- Input drift: image statistics or embedding distance from the training distribution.
- System: latency and thermal throttling.
- Compare canary and control cohorts matched by condition; do not compare against a global average.
- Aggregate on the device, upload summaries; upload raw clips only on triggers.
- Delayed truth: label a small stratified audit sample every week to calibrate the proxies.

### 5. Labels with limited budget and time

- Spend on evaluation first: a small, stratified, carefully labelled test set per slice. A trustworthy test set is worth more than extra training labels.
- Choose what to label: model uncertainty, old-vs-new disagreement, intervention events, rare slices. Not random frames.
- Pre-label with a large offline model and have people correct; label key frames and propagate within a sequence.
- Free labels: the path a human-driven tractor took is traversable ground; stereo/LiDAR geometry gives obstacle candidates.
- QA a sample of labels; track label version.

### Data imbalance

First ask which kind: class imbalance (few people, many trees) or condition imbalance (lots of sunny data, little fog).

- Measure it: counts and metrics per class and per slice. Aggregate numbers hide it.
- Data: mine more of the rare case from the unlabeled pool (triggers, embedding similarity search), targeted collection, dedupe the over-represented near-identical frames, augmentation (lighting/weather, copy-paste for rare objects), synthetic data.
- Training: balanced or weighted sampler, class-weighted loss, focal loss.
- Evaluation: stratified test set with a minimum count per slice; per-class thresholds.
- Caveats: oversampling a handful of examples overfits to them, so real data beats resampling; reweighting shifts calibration, so re-tune thresholds.

## What went well

- 

## What went badly

- 

## What the interviewer seemed to be looking for

- Release discipline for a safety-relevant model on edge hardware; awareness that server and Orin results differ; practical answers under label and connectivity constraints.
