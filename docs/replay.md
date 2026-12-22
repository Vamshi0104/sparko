# Offline strategy replay

This experimental tool compares **one decision at a time** on a finite set of anonymous contexts. It never contacts a Spark session, explores live actions, changes a cache or installs a runtime policy. Calling Sparko.enable does not run replay. Historical reports without the original logging probabilities are insufficient.

## Reproduce the experiment

Run `bash scripts/check.sh --bandit` in the development environment. The [simulator](../tests/bandit_replay.py) runs against the rebuilt wheel. It emits six synthetic comparisons and one GC timeline as JSON lines after the checks. The three nominal runs use independent seeds with the same six contexts. Further runs remove action support, bias assignment and reverse latency preferences. Known potential outcomes are available only to the simulator and oracle evaluation. Training receives the chosen outcome only.

For each run, the two frozen challengers train on 1,600 decisions per context. Evaluation uses 800 later decisions per context and a different seed. Inspect the per-context training support, the held baseline and challenger values, and the abstention counts. The oracle evaluates expected rewards without latency noise. It can score simulated alternatives even when the logged sample cannot estimate a policy value. Never substitute an oracle value for a missing estimate. Performance on these constructed gaps says nothing about operational savings.

## Decision boundary

Use `sparko.bandit.boundary` with the deterministic [score](scoring.md) for the proposed storage level. Explicitly mark a safe decision boundary. Provide alternate scores only for the same candidate object, window, policy, forecast and safety conditions. The result is an anonymous cell keyed by forecast reads, rounded pressure percent, current storage level, rule action and exact feasible actions.

- Without a safe boundary or when the rule vetoes an admission, the only choice is to leave storage unchanged.
- For a future admission the model can skip or select a separately approved MEMORY_ONLY, MEMORY_AND_DISK or DISK_ONLY option. It cannot change an existing registration's storage level.
- For an incumbent, retain means leave it alone. A release scenario requires deterministic eviction advice, exclusive ownership at the same level, an explicit exclusive lease and no pending users. Those last two flags are hypothetical evidence in replay only. They confer no privileges in Spark.

Anonymous cells are simulator inputs. They are not ownership proofs or reusable permissions. Pass fresh scores at every boundary. Do not merge workloads with different reward distributions simply because their coarse keys match.

## Logged evidence

Use an ordered tuple of version 1 Logged values. Each contains a contiguous integer step, increasing decision time in ms, cell, versioned logger, full propensity vector in integer basis points in cell action order, chosen action, feedback availability time and cost. Windows have at most 32,768 events and 64 cells. Provide the complete decision stream including pending events. Do not discard slow, failed or inconvenient choices. No part of the experiment reconstructs missing historical probabilities.

Use `probabilities(cell, logger, step)` only for the specified synthetic logging designs. Balanced splits 10,000 points evenly, biased assigns the rule 9,000 on odd steps or 6,000 on even steps, and fixed assigns the rule all 10,000. Remainders go to earlier actions. A single allowed action always receives full support. The logger must be fixed for the replay window. Contradictory probabilities, impossible choices, mixed versions, duplicate steps and invalid costs reject the window. Missing probabilities or pending outcomes suppress estimates for the affected cell.

```pycon
>>> from sparko.bandit import Cell, Cost, Logged, fit, probabilities
>>> cell = Cell(2, 35, "MEMORY_ONLY", ("skip", "MEMORY_ONLY"))
>>> probabilities(cell, "fixed-v1", 0)
(0, 10000)
>>> row = Logged(0, 1000, cell, "fixed-v1", (0, 10000), "MEMORY_ONLY", 1300, Cost(200, 40, 0, 0))
>>> policy = fit((row,), logger="fixed-v1", cutoff_ms=1500, version="pressure-v1")
>>> policy.decide(cell, 2000, enabled=True).reason
'incomplete_support'
>>> policy.decide(cell, 2000).reason
'disabled'

```

## Reward and uncertainty

Maximize the negative of total cost in millisecond equivalents. Add elapsed ms, 0.25 per task GC ms, 2 per MiB spilled and 1 per GiB-second of memory occupancy. The memory input is MiB multiplied by milliseconds. These penalties express risk preferences, even when latency already includes those costs. They do not estimate extra elapsed time. Reject total cost outside 0–1,000. Oracle regret is the expected reward of the best feasible action minus that of the replay choice.

For each context and target action, weight matching rows by the inverse of the assigned probability. Divide weighted reward by the sum of weights. Effective sample size is the squared sum of weights divided by the sum of squared weights. Require at least 2 percent support throughout and effective size at least 40. Training requires support for all feasible arms. The held-out estimate requires support for each selected action, including deterministic fallback. A missing cell estimate withholds the entire corresponding value.

For K simultaneous estimates the weighted Hoeffding radius is `1000 * sqrt(log(2*K/0.05) / (2*ESS))`. The 95 percent bounds assume independent bounded rewards, assignment independent of potential outcomes conditional on context, accurate logged probabilities and a stationary conditional mean within each window. They condition on realized assignments and context frequencies. They do not cover hidden confounding, serial dependence, repeated policy selection or future drift. Aggregate cell means and radii with observed context shares. Aggregate ESS is the reciprocal of the sum of squared shares divided by the respective cell ESS.

Both policies require a lower bound above all competing upper bounds. To depart from the deterministic action, margin-v1 additionally requires 25 ms separation from the rule. Pressure-v1 adds half the pressure percentage and 100 times the fraction of mature logging events with at least 100 task GC ms. This is a descriptive risk hurdle for the next epoch, not an off-policy estimate of GC. Scores and thresholds are frozen before evaluation. A new fit uses a separate completed window.

Call `evaluate(policy, held, cutoff_ms=end_ms, enabled=True)` only with later steps and times. The bandit abstains on incomplete evidence, overlap with the training time, unknown versions, uncertainty or changed contexts. Invalid evaluation windows raise ValueError. **Disable in one step** by omitting enabled or setting it to False. Keep an earlier immutable policy object for offline rollback, then evaluate it on fresh evidence. No policy is saved automatically. Do not promote a challenger without independent approval and new operational evidence.

## GC timeline

Use `timeline` with six contiguous ten-second Pulse records for one executor, local cache ordinals and timed activities. The existing GC rule compares the first and last three medians and checks for cache creation in the first post-change bucket. Output includes storage and GC fraction changes, concurrent activities and alternative explanations. Missing coverage yields unknown. Even an observed association has at most low confidence. No dataset is assigned a causal effect. Such a claim would require a separately controlled paired intervention with verified matching and competing activity controlled.
