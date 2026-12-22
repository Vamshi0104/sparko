# Offline historical prediction

Use this opt-in experiment to compare decisions on paired local trials. The runtime still uses deterministic safety rules. A shadow vote has no execution path, Spark handle, cache ownership or budget authority. No training, history access or network communication happens on enable. The existing snapshot continues to report that automatic historical policy is unavailable.

## Collecting evidence

Use one dedicated, owner-only local POSIX directory per project, mode 0700, outside the repository. Only use directories and pins you control. Pick a random anonymous integer group from 0 through 65535 per workload family, keeping related versions in the same group and avoiding collisions. Never use a path, table name, hash of source text or application ID as a group. No plan, user name, raw report or Spark identifier is required.

Call `Context.capture(fixed_score, group=group, executor_bytes=capacity, used_bytes=used, uncertainty_ppm=error)` before either arm. Use a real prior evidence window, an explicit future read forecast and the same deterministic scoring policy across a comparison. Capture uses observed bytes when available and otherwise an estimate. It also records lineage depth, observed uses, memory and disk spill bytes, and the GC fraction in parts per million. Supply the executor memory and forecast uncertainty available at decision time. Missing fields stay unknown. Group, clock, rule and outcomes never enter the feature vector.

Use `Outcome(wall_ms, gc_ms, spill_bytes)` for each successful measured arm. GC is a sum across tasks and can overlap. Use the same spill definition throughout. For ordinary logs supply only the observed arm to `Trial(before, finished_ms, stock, cached)`, leaving the other as None. They cannot train a model. For a controlled pair set `verified_pair=True` only after verifying equal inputs, identical work, settings, resources, outputs and schemas, clean isolated cache lifetimes, randomized ordering, complete metrics and actual use of the specified storage level. Include the cost of filling and clearing the cache. These are caller attestations. Sparko cannot recover them from a log or infer the missing arm. Neither this experiment nor GC timing establishes a causal attribution.

## Running a shadow replay

The standard library suffices for the median baseline and inference. The native trainer remains an isolated research adapter. The ml extra was removed following [the LightGBM advisory](https://github.com/advisories/GHSA-fhjh-xqqj-cjf5). The adapter trains on numeric synthetic data and exports bounded splits. Never import external native models or enable SHAP prediction. Require a reviewed fixed dependency, export parity and fresh testing before restoring an installation extra. Do not run training in a Spark callback. The following example checks cold start without reading or writing a history file.

```pycon
>>> from pathlib import Path
>>> from tempfile import TemporaryDirectory
>>> from sparko import Config
>>> from sparko.prediction import Project
>>> config = Config(mode="recommend", advanced_policy="phase3")
>>> with TemporaryDirectory() as folder:
...     project = Project(Path(folder))
...     print(project.load(config, None, now_ms=100).status)
no_history

```

You can also pass an existing handle's `opt.config`. Use `pin = project.save(config, tuple(history), cut_ms=cut, now_ms=fitted, method="median")` with UTC epoch milliseconds. Save a separate candidate using method `"lightgbm"` only for an explicit comparison. Keep the returned SHA-256 pins outside the data directory. A digest verifies bytes against an independently trusted pin. It cannot authenticate an arbitrary file and pin supplied together.

Load with `model = project.load(config, pin, now_ms=now)`. Inspect `model.status`, `model.history`, `model.calibration_count` and `model.predict(before)`. Use `evaluate(model, tuple(later_pairs))` on later, disjoint workload groups. The shadow can veto a cache recommendation or agree with it. It abstains on deterministic refusals and uncertainty. Replay retains the original rule on abstention. Saved wall time is stock minus cached. Extra GC is cached minus stock. Realized ROI is the percentage of stock elapsed time saved. Regret is elapsed time above the faster observed arm, including fallback decisions. Check coverage and mean interval width separately for each target and report the number of eligible predictions.

- Each snapshot accepts at most 1024 records from the last 30 days and at most 2 MiB of JSON. Split by both group and time. Complete training by the cut, calibrate afterward through the fit timestamp and evaluate later. Each group and decision timestamp pair must be unique.
- Require at least 48 usable training pairs across six groups at one level and 16 supported calibration pairs across three other groups. Match by size bucket (binary magnitude), depth and forecast reads. Require five neighbors across three groups and reject features outside their observed ranges. These are engineering gates, not statistical proof.
- Two optional shallow tree ensembles use only numeric pre-decision inputs. Export checks predictions against the trainer. Inference reads validated numerical splits and leaves without deserializing native code. Calibration uses the absolute residual at rank ceil(0.9 × (n + 1)) for each target. Nominal 90% intervals are marginal, with no coverage guarantee under workload dependence or drift.
- Revert by selecting an earlier trusted, compatible pin or passing None. Both loading and forecasting enforce a seven-day window from fitting. Missing, invalid or unsupported models and unknown features fall back to the deterministic decision. Expiration disables use. Owners must delete old files and backups according to project retention requirements.

Run `bash scripts/check.sh --prediction` for the default offline checks. Set ML_PYTHON to a prepared interpreter to require the optional training lane. On macOS ML_LIBRARY_PATH can supply a local OpenMP library directory. The seeded [synthetic replay](../tests/shadow.py) demonstrates mechanics only. No estimated improvement is established.
