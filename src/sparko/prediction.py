"""Explicit offline shadow replay. Never controls Spark or changes a Score."""

import hashlib
import json
import math
import os
import re
import tempfile
from dataclasses import asdict, astuple, dataclass, fields
from importlib import import_module
from pathlib import Path
from statistics import median
from typing import Any

from .adapters import AdapterError
from .api import Config
from .economics import LEVELS, count
from .history import _private
from .reporting import _unique
from .scoring import Score

DAY = 86_400_000
LIMIT = 2**21
VERSION = "4.6.0"
_METHODS = ("median", "lightgbm")
_TARGETS = ("saved_ms", "extra_gc_ms")


@dataclass(frozen=True, slots=True)
class Features:
    """Only values available at decision time, fractions in parts per million."""

    size_bytes: int | None
    depth: int | None
    future_reads: int | None
    observed_uses: int | None
    executor_bytes: int | None
    used_bytes: int | None
    gc_ppm: int | None
    memory_spill_bytes: int | None
    disk_spill_bytes: int | None
    uncertainty_ppm: int | None

    def __post_init__(self) -> None:
        if any(x is not None and not count(x) for x in astuple(self)):
            raise ValueError("invalid feature")
        if (
            (self.gc_ppm or 0) > 1000000
            or (self.uncertainty_ppm or 0) > 1000000
            or self.executor_bytes == 0
            or (
                self.used_bytes is not None
                and self.executor_bytes is not None
                and self.used_bytes > self.executor_bytes
            )
        ):
            raise ValueError("invalid feature range")

    @property
    def vector(self) -> tuple[int, ...]:
        return tuple(v for v in astuple(self) if v is not None)


_COLUMNS = [f.name for f in fields(Features)]


@dataclass(frozen=True, slots=True)
class Context:
    group: int
    as_of_ms: int
    level: str
    rule: str
    features: Features

    def __post_init__(self) -> None:
        if not (
            count(self.group)
            and self.group <= 65535
            and count(self.as_of_ms)
            and type(self.level) is str
            and self.level in LEVELS
            and type(self.rule) is str
            and self.rule in ("cache", "skip", "evict")
            and type(self.features) is Features
        ):
            raise ValueError("invalid context")

    @classmethod
    def capture(
        cls,
        score: Score,
        *,
        group: int,
        executor_bytes: int | None,
        used_bytes: int | None,
        uncertainty_ppm: int | None,
    ) -> "Context":
        candidate = score.decision.candidate
        w = candidate.evidence
        if (
            w.end_epoch_ms is None
            or w.end_epoch_ms > score.as_of_ms
            or w.start_epoch_ms is None
            or w.start_epoch_ms >= w.end_epoch_ms
            or (score.newest_ms is not None and score.newest_ms > score.as_of_ms)
        ):
            raise ValueError("require past evidence")
        gc = score.conditions.gc_fraction
        size = (
            w.observed_size_bytes
            if w.observed_size_bytes is not None
            else candidate.estimated_size_bytes
        )
        return cls(
            group,
            score.as_of_ms,
            score.level,
            score.decision.action.value,
            Features(
                size,
                candidate.fingerprint.lineage_depth if candidate.fingerprint else None,
                score.future_reads,
                w.observed_uses,
                executor_bytes,
                used_bytes,
                None if gc is None else round(gc * 1000000),
                w.memory_spill_bytes,
                w.disk_spill_bytes,
                uncertainty_ppm,
            ),
        )


@dataclass(frozen=True, slots=True)
class Outcome:
    wall_ms: int
    gc_ms: int
    spill_bytes: int

    def __post_init__(self) -> None:
        if not all(count(x) for x in astuple(self)) or not 0 < self.wall_ms <= 30 * DAY:
            raise ValueError("invalid outcome")


@dataclass(frozen=True, slots=True)
class Trial:
    """One experiment, or one factual observation. No inferred comparison arm."""

    before: Context
    finished_ms: int
    stock: Outcome | None
    cached: Outcome | None
    verified_pair: bool = False

    def __post_init__(self) -> None:
        if (
            type(self.before) is not Context
            or not count(self.finished_ms)
            or self.finished_ms <= self.before.as_of_ms
            or type(self.verified_pair) is not bool
            or any(
                x is not None and type(x) is not Outcome
                for x in (self.stock, self.cached)
            )
            or (self.stock is None and self.cached is None)
            or (self.verified_pair and (self.stock is None or self.cached is None))
            or any(
                arm is not None
                and arm.wall_ms > self.finished_ms - self.before.as_of_ms
                for arm in (self.stock, self.cached)
            )
        ):
            raise ValueError("invalid trial")

    @property
    def usable(self) -> bool:
        return (
            self.verified_pair
            and len(self.before.features.vector) == len(_COLUMNS)
            and self.before.rule != "evict"
        )

    @property
    def realized_roi_percent(self) -> float | None:
        if not self.verified_pair or self.stock is None or self.cached is None:
            return None
        return 100 * (self.stock.wall_ms - self.cached.wall_ms) / self.stock.wall_ms

    @property
    def labels(self) -> tuple[int, int]:
        if not self.usable or self.stock is None or self.cached is None:
            raise ValueError("matched arms required")
        return (
            self.stock.wall_ms - self.cached.wall_ms,
            self.cached.gc_ms - self.stock.gc_ms,
        )


def _decode(row: dict[str, Any]) -> Trial:
    ctx = row["before"]
    ctx["features"] = Features(**ctx["features"])
    row["before"] = Context(**ctx)
    for key in ("stock", "cached"):
        if row[key] is not None:
            row[key] = Outcome(**row[key])
    return Trial(**row)


def _validate(rows: tuple[Trial, ...]) -> None:
    if (
        type(rows) is not tuple
        or len(rows) > 1024
        or any(type(t) is not Trial for t in rows)
    ):
        raise ValueError("invalid history")
    if len({(t.before.group, t.before.as_of_ms) for t in rows}) != len(rows):
        raise ValueError("duplicate trial")


def _match(ctx: Context) -> tuple[int, int, int]:
    f = ctx.features
    return (f.size_bytes or 0).bit_length(), f.depth or 0, f.future_reads or 0


def _support(rows: tuple[Trial, ...], ctx: Context) -> tuple[Trial, ...]:
    x = ctx.features.vector
    if (
        len(x) != len(_COLUMNS)
        or ctx.rule == "evict"
        or not rows
        or rows[0].before.level != ctx.level
    ):
        return ()
    matches = tuple(t for t in rows if _match(t.before) == _match(ctx))
    if len(matches) < 5 or len({t.before.group for t in matches}) < 3:
        return ()
    for i, column in enumerate(
        zip(*(t.before.features.vector for t in matches), strict=True)
    ):
        if not min(column) <= x[i] <= max(column):
            return ()
    return matches


# Persist only bounded numerical splits and leaves. No pickle, executable
# callbacks, source names, native model parser or training environment paths.
def _tree(node: dict[str, Any]) -> Any:
    if "leaf_value" in node:
        return float(node["leaf_value"])
    if node["decision_type"] != "<=":
        raise ValueError("unknown split")
    return [
        node["split_feature"],
        float(node["threshold"]),
        _tree(node["left_child"]),
        _tree(node["right_child"]),
    ]


def _number(x: Any) -> bool:
    return type(x) is float and math.isfinite(x) and abs(x) <= 2**64


def _check_tree(tree: Any, depth: int = 0) -> None:
    if _number(tree):
        return
    if (
        depth >= 3
        or type(tree) is not list
        or len(tree) != 4
        or not count(tree[0])
        or tree[0] >= len(_COLUMNS)
        or not _number(tree[1])
    ):
        raise ValueError("incompatible tree")
    for child in tree[2:]:
        _check_tree(child, depth + 1)


def _predict(trees: list[Any], x: tuple[int, ...]) -> float:
    value = 0.0
    for tree in trees:
        while isinstance(tree, list):
            tree = tree[2 if x[tree[0]] <= tree[1] else 3]
        value += tree
    return value


def _train(rows: tuple[Trial, ...]) -> list[list[Any]]:
    lgb = import_module("lightgbm")
    if lgb.__version__ != VERSION:
        raise ValueError("incompatible trainer")
    np = import_module("numpy")
    matrix = np.array([r.before.features.vector for r in rows], dtype="float64")
    params = {
        "objective": "regression_l1",
        "num_leaves": 8,
        "max_depth": 3,
        "min_data_in_leaf": 5,
        "num_threads": 1,
        "deterministic": True,
        "force_col_wise": True,
        "verbosity": -1,
        "seed": 20017,
    }
    models = []
    for i in range(2):
        data = lgb.Dataset(matrix, label=[r.labels[i] for r in rows])
        booster = lgb.train(params, data, num_boost_round=24)
        trees = [_tree(t["tree_structure"]) for t in booster.dump_model()["tree_info"]]
        for tree in trees:
            _check_tree(tree)
        for r, y in zip(rows, booster.predict(matrix, num_threads=1), strict=True):
            if not math.isclose(
                _predict(trees, r.before.features.vector), y, abs_tol=1e-6
            ):
                raise ValueError("incompatible export")
        models.append(trees)
    return models


def _centers(
    matched: tuple[Trial, ...], ctx: Context, models: list[list[Any]]
) -> tuple[float, float]:
    if models:
        return _predict(models[0], ctx.features.vector), _predict(
            models[1], ctx.features.vector
        )
    return median([t.labels[0] for t in matched]), median(
        [t.labels[1] for t in matched]
    )


@dataclass(frozen=True, slots=True)
class Interval:
    center: float
    low: float
    high: float


@dataclass(frozen=True, slots=True)
class Estimate:
    rule: str
    shadow: str | None
    reason: str
    matches: int = 0
    saved_ms: Interval | None = None
    extra_gc_ms: Interval | None = None

    @property
    def replay(self) -> str:
        return self.shadow or self.rule


@dataclass(frozen=True, slots=True)
class Shadow:
    status: str
    fitted_ms: int = 0
    expires_ms: int = 0
    history: tuple[Trial, ...] = ()
    train: tuple[Trial, ...] = ()
    models: tuple[list[Any], ...] = ()
    widths: tuple[float, ...] = ()
    calibration_count: int = 0

    def predict(self, ctx: Context) -> Estimate:
        """A separate replay vote. No write handle or replacement Decision."""
        if self.status not in _METHODS:
            return Estimate(ctx.rule, None, self.status)
        if not self.fitted_ms < ctx.as_of_ms < self.expires_ms:
            return Estimate(ctx.rule, None, "outside_window")
        matched = _support(self.train, ctx)
        if not matched:
            return Estimate(ctx.rule, None, "drift_or_missing")
        centers = _centers(matched, ctx, list(self.models))
        wall, gc = (
            Interval(c, c - w, c + w) for c, w in zip(centers, self.widths, strict=True)
        )
        vote = None
        reason = "uncertain"
        if ctx.rule != "cache":
            reason = "rule_veto"
        elif wall.high <= 0 or gc.low > 0:
            vote, reason = "skip", "loss_or_gc"
        elif wall.low > 0 and gc.high <= 0:
            vote, reason = "cache", "supported"
        return Estimate(ctx.rule, vote, reason, len(matched), wall, gc)


def _split(
    rows: tuple[Trial, ...], cut: int, now: int
) -> tuple[tuple[Trial, ...], tuple[Trial, ...]]:
    _validate(rows)
    if (
        not count(cut)
        or not count(now)
        or cut >= now
        or any(
            r.finished_ms > now
            or r.before.as_of_ms < now - 30 * DAY
            or r.before.as_of_ms <= cut < r.finished_ms
            for r in rows
        )
    ):
        raise ValueError("invalid periods")
    a = tuple(t for t in rows if t.finished_ms <= cut)
    b = tuple(t for t in rows if t.before.as_of_ms > cut)
    if {t.before.group for t in a} & {t.before.group for t in b}:
        raise ValueError("overlapping workloads")
    return tuple(t for t in a if t.usable), tuple(t for t in b if t.usable)


def _enough(train: tuple[Trial, ...], cal: tuple[Trial, ...]) -> bool:
    return (
        len(train) >= 48
        and len({t.before.group for t in train}) >= 6
        and len({t.before.level for t in train}) == 1
        and len(cal) >= 16
        and len({t.before.group for t in cal}) >= 3
    )


def _encode(data: dict[str, Any]) -> bytes:
    return json.dumps(
        data, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


class Project:
    """One caller-selected private local directory per project. Retain pins separately."""

    def __init__(self, directory: Path) -> None:
        if not directory.is_absolute():
            raise ValueError("absolute path required")
        self.directory = directory

    def save(
        self,
        config: Config,
        rows: tuple[Trial, ...],
        *,
        cut_ms: int,
        now_ms: int,
        method: str = "median",
    ) -> str:
        if (
            config.advanced_policy != "phase3"
            or type(method) is not str
            or method not in _METHODS
        ):
            raise ValueError("explicit phase3 selection required")
        _private(self.directory, directory=True)
        train, cal = _split(rows, cut_ms, now_ms)
        cal = tuple(t for t in cal if _support(train, t.before))
        status = "no_history" if not rows else "insufficient_pairs"
        models: list[list[Any]] = []
        if _enough(train, cal):
            status = method
            if method == "lightgbm":
                try:
                    models = _train(train)
                except Exception:
                    # The optional trainer defines its own Exception subclasses.
                    # Do not persist native error text or catch interrupts.
                    status = "trainer_unavailable"
        data = {
            "schema": 1,
            "columns": _COLUMNS,
            "targets": list(_TARGETS),
            "method": method,
            "trainer": VERSION if method == "lightgbm" else None,
            "status": status,
            "cut_ms": cut_ms,
            "now_ms": now_ms,
            "rows": [asdict(t) for t in rows],
            "models": models,
        }
        raw = _encode(data)
        if len(raw) > LIMIT:
            raise ValueError("snapshot too large")
        pin = hashlib.sha256(raw).hexdigest()
        with tempfile.NamedTemporaryFile(dir=self.directory, delete=False) as f:
            path = Path(f.name)
            try:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
                os.replace(path, self.directory / (pin + ".json"))
            finally:
                path.unlink(missing_ok=True)
        return pin

    def load(self, config: Config, pin: str | None, *, now_ms: int) -> Shadow:
        if config.advanced_policy != "phase3":
            return Shadow("disabled")
        if pin is None:
            return Shadow("no_history")
        try:
            if (
                type(pin) is not str
                or not re.fullmatch("[0-9a-f]{64}", pin)
                or not count(now_ms)
            ):
                return Shadow("invalid_pin")
            _private(self.directory, directory=True)
            path = self.directory / (pin + ".json")
            _private(path)
            with path.open("rb") as f:
                raw = f.read(LIMIT + 1)
            if len(raw) > LIMIT or hashlib.sha256(raw).hexdigest() != pin:
                return Shadow("invalid_digest")
            data = json.loads(raw, object_pairs_hook=_unique)
            if (
                set(data)
                != {
                    "schema",
                    "columns",
                    "targets",
                    "method",
                    "status",
                    "trainer",
                    "cut_ms",
                    "now_ms",
                    "rows",
                    "models",
                }
                or type(data["schema"]) is not int
                or data["schema"] != 1
                or data["columns"] != _COLUMNS
                or data["targets"] != list(_TARGETS)
                or data["method"] not in _METHODS
            ):
                return Shadow("schema_drift")
            fitted = data["now_ms"]
            if not count(fitted) or not fitted <= now_ms < fitted + 7 * DAY:
                return Shadow("expired_or_future")
            if type(data["rows"]) is not list or len(data["rows"]) > 1024:
                raise ValueError
            rows = tuple(_decode(row) for row in data["rows"])
            train, cal = _split(rows, data["cut_ms"], fitted)
            pairs = [(t, m) for t in cal if (m := _support(train, t.before))]
            if not _enough(train, tuple(t for t, _ in pairs)):
                return Shadow(
                    "insufficient_pairs" if rows else "no_history", history=rows
                )
            method = data["method"]
            if data["status"] == "trainer_unavailable":
                return Shadow("trainer_unavailable", history=rows)
            if data["status"] != method or data["trainer"] != (
                VERSION if method == "lightgbm" else None
            ):
                return Shadow("incompatible_model")
            models = data["models"]
            if type(models) is not list or len(models) != (
                2 if method == "lightgbm" else 0
            ):
                return Shadow("missing_model")
            for ensemble in models:
                if type(ensemble) is not list or not 1 <= len(ensemble) <= 24:
                    return Shadow("incompatible_model")
                for tree in ensemble:
                    _check_tree(tree)
            residuals = [[], []]  # type: list[list[float]]
            for t, matched in pairs:
                centers = _centers(matched, t.before, models)
                for i in range(2):
                    residuals[i].append(abs(centers[i] - t.labels[i]))
            rank = math.ceil(0.9 * (len(pairs) + 1)) - 1
            widths = tuple(sorted(errors)[rank] for errors in residuals)
            return Shadow(
                method,
                fitted,
                fitted + 7 * DAY,
                rows,
                train,
                tuple(models),
                widths,
                len(pairs),
            )
        except (
            OSError,
            AdapterError,
            TypeError,
            KeyError,
            ValueError,
            AttributeError,
            OverflowError,
            RecursionError,
        ):
            return Shadow("invalid_artifact")


def evaluate(shadow: Shadow, held: tuple[Trial, ...]) -> dict[str, Any]:
    """Offline only. Retain every abstention in realized policy totals."""
    _validate(held)
    if (
        not held
        or shadow.status not in _METHODS
        or any(
            not t.usable or not shadow.fitted_ms < t.before.as_of_ms < shadow.expires_ms
            for t in held
        )
        or {t.before.group for t in shadow.history} & {t.before.group for t in held}
    ):
        raise ValueError("need disjoint later matched trials")
    results: dict[str, Any] = {
        "pairs": len(held),
        "method": shadow.status,
        "calibration_pairs": shadow.calibration_count,
    }
    votes = [shadow.predict(t.before) for t in held]
    results["abstained"] = sum(v.shadow is None for v in votes)
    for key in _TARGETS:
        hits = 0
        widths: list[float] = []
        for t, v in zip(held, votes, strict=True):
            interval = getattr(v, key)
            if interval is not None:
                widths.append(interval.high - interval.low)
                hits += int(
                    interval.low <= t.labels[_TARGETS.index(key)] <= interval.high
                )
        results[key] = {
            "covered": hits,
            "predicted": len(widths),
            "nominal": 0.9,
            "coverage": hits / len(widths) if widths else None,
            "mean_width_ms": sum(widths) / len(widths) if widths else None,
        }
    for policy in ("rule", "replay"):
        wall = gc = spill = regret = caches = 0
        for t, v in zip(held, votes, strict=True):
            assert t.stock is not None and t.cached is not None
            cache = getattr(v, policy) == "cache"
            actual = t.cached if cache else t.stock
            caches += int(cache)
            wall += actual.wall_ms
            gc += actual.gc_ms
            spill += actual.spill_bytes
            regret += actual.wall_ms - min(t.stock.wall_ms, t.cached.wall_ms)
        results[policy] = {
            "cache": caches,
            "wall_ms": wall,
            "gc_ms": gc,
            "spill_bytes": spill,
            "regret_ms": regret,
        }
    return results
