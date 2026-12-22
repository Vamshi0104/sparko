import hashlib
import json
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from shadow import CFG, CUT, NOW, cases, example
from test_scoring import SAFE, C, run

from sparko import Config, Sparko
from sparko.adapters import AdapterError
from sparko.domain import Action, Effect
from sparko.prediction import DAY, Context, Outcome, Project, Shadow, Trial, evaluate
from sparko.scoring import PROFILES

HISTORY = cases(0, 16)
HELD = cases(16, 22)
QUERY = HELD[-1].before


def freeze(
    folder: Path, rows: tuple[Trial, ...] = HISTORY, method: str = "median"
) -> str:
    return Project(folder).save(CFG, rows, cut_ms=CUT, now_ms=NOW, method=method)


def restore(folder: Path, pin: str | None, now: int = NOW) -> Shadow:
    return Project(folder).load(CFG, pin, now_ms=now)


def fallback(model: Shadow, reason: str) -> None:
    assert model.status == reason
    for rule in ("cache", "skip", "evict"):
        result = model.predict(replace(QUERY, rule=rule))
        assert (
            result.replay == rule and result.shadow is None and result.saved_ms is None
        )


def test_cold_unpaired_and_insufficient(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "sparko.prediction.import_module", lambda name: pytest.fail("early import")
    )
    fallback(restore(tmp_path, None), "no_history")
    fallback(restore(tmp_path, freeze(tmp_path, ())), "no_history")
    for rows in (
        HISTORY[:47] + HISTORY[96:],
        HISTORY[:111],
        tuple(replace(r, verified_pair=False, cached=None) for r in HISTORY),
        tuple(replace(r, verified_pair=False) for r in HISTORY),
    ):
        model = restore(tmp_path, freeze(tmp_path, rows, "lightgbm"))
        fallback(model, "insufficient_pairs")
        assert model.history == rows
    with pytest.raises(ValueError):
        replace(HISTORY[0], stock=None)
    with pytest.raises(ValueError):
        _ = replace(HISTORY[0], verified_pair=False).labels


def test_consent_private_rollback_and_expiration(tmp_path: Path) -> None:
    project = Project(tmp_path)
    with pytest.raises(ValueError):
        project.save(Config(), HISTORY, cut_ms=CUT, now_ms=NOW)
    assert not list(tmp_path.iterdir())
    pin = freeze(tmp_path)
    path = tmp_path / (pin + ".json")
    assert path.stat().st_mode & 0o777 == 0o600
    assert not any(
        v in path.read_text()
        for v in ("PRIVATE_SENTINEL", "a" * 64, "source_tables", "logical_hash", "plan")
    )
    fallback(project.load(Config(), pin, now_ms=NOW), "disabled")
    fallback(restore(tmp_path, pin, NOW - 1), "expired_or_future")
    fallback(restore(tmp_path, pin, NOW + 7 * DAY), "expired_or_future")
    fallback(restore(tmp_path, "../foreign"), "invalid_pin")
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    fallback(restore(other, pin), "invalid_artifact")
    new = freeze(tmp_path, HISTORY[:8])
    fallback(restore(tmp_path, new), "insufficient_pairs")
    model = restore(tmp_path, pin)
    assert model.status == "median" and model.calibration_count == 32
    assert (
        model.predict(replace(QUERY, as_of_ms=NOW + 7 * DAY)).reason == "outside_window"
    )
    path.chmod(0o644)
    fallback(restore(tmp_path, pin), "invalid_artifact")
    path.chmod(0o600)
    path.write_text("{}")
    fallback(restore(tmp_path, pin), "invalid_digest")
    path.unlink()
    path.symlink_to(tmp_path / (new + ".json"))
    fallback(restore(tmp_path, pin), "invalid_artifact")
    other.chmod(0o755)
    with pytest.raises(AdapterError):
        freeze(other)


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"schema": True}, "schema_drift"),
        ({"columns": ["future"]}, "schema_drift"),
        (
            {"method": "lightgbm", "status": "lightgbm", "trainer": "0"},
            "incompatible_model",
        ),
        (
            {"method": "lightgbm", "status": "lightgbm", "trainer": "4.6.0"},
            "missing_model",
        ),
        (
            {
                "method": "lightgbm",
                "status": "lightgbm",
                "trainer": "4.6.0",
                "models": [[["text", 1, 2, 3]], [1.0]],
            },
            "invalid_artifact",
        ),
        ({"rows": [{}]}, "invalid_artifact"),
        ({"extra": 123}, "schema_drift"),
    ],
)
def test_bad_artifacts(tmp_path: Path, change: dict[str, Any], reason: str) -> None:
    path = tmp_path / (freeze(tmp_path) + ".json")
    raw = json.dumps(json.loads(path.read_text()) | change).encode()
    pin = hashlib.sha256(raw).hexdigest()
    path.write_bytes(raw)
    path.rename(tmp_path / (pin + ".json"))
    fallback(restore(tmp_path, pin), reason)


def test_missing_optional_trainer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "lightgbm", None)
    fallback(
        restore(tmp_path, freeze(tmp_path, method="lightgbm")), "trainer_unavailable"
    )


def test_leakage_rejections(tmp_path: Path) -> None:
    for rows in (
        HISTORY + (HISTORY[0],),
        HISTORY + (HELD[0],),
        HISTORY + (replace(HISTORY[0], finished_ms=CUT + 1),),
        HISTORY
        + (
            replace(
                HISTORY[-1],
                before=replace(HISTORY[-1].before, group=0),
            ),
        ),
    ):
        with pytest.raises(ValueError):
            freeze(tmp_path, rows)
    model = restore(tmp_path, freeze(tmp_path))
    for held in (
        (),
        HISTORY[:2],
        (replace(HELD[0], before=replace(HELD[0].before, group=1)),),
        (replace(HELD[0], verified_pair=False),),
    ):
        with pytest.raises(ValueError):
            evaluate(model, held)
    with pytest.raises(ValueError):
        Context.capture(
            replace(run(), as_of_ms=1),
            group=1,
            executor_bytes=10,
            used_bytes=1,
            uncertainty_ppm=0,
        )
    # Flip held-out observations. They must never change the pre-decision forecast.
    altered = replace(HELD[0], stock=Outcome(1, 0, 0))
    assert model.predict(altered.before) == model.predict(HELD[0].before)
    assert evaluate(model, (altered,)) != evaluate(model, HELD[:1])


def test_median_calibration_regret_drift(tmp_path: Path) -> None:
    model = restore(tmp_path, freeze(tmp_path))
    report = evaluate(model, HELD)
    assert (
        report["saved_ms"]["covered"] == 41 and report["extra_gc_ms"]["covered"] == 48
    )
    assert report["rule"]["regret_ms"] == 27615
    assert report["rule"] == report["replay"] and report["abstained"] == 48
    assert model.predict(QUERY).matches == 12
    for feature in (
        replace(QUERY.features, gc_ppm=None),
        replace(QUERY.features, size_bytes=1),
        replace(QUERY.features, gc_ppm=999999),
    ):
        pred = model.predict(replace(QUERY, features=feature))
        assert pred.shadow is None and pred.reason == "drift_or_missing"
    with pytest.raises(ValueError):
        replace(QUERY.features, depth=True)
    with pytest.raises(ValueError):
        replace(QUERY.features, used_bytes=2**40)
    with pytest.raises(ValueError):
        replace(QUERY, group=json.loads('"sensitive"'))
    with pytest.raises(ValueError):
        replace(example(0, 0), finished_ms=0)


def test_known_effects_and_safety_veto(tmp_path: Path) -> None:
    positive = tuple(
        replace(t, stock=Outcome(200, 50, 0), cached=Outcome(100, 20, 0))
        for t in HISTORY
    )
    model = restore(tmp_path, freeze(tmp_path, positive))
    vote = model.predict(QUERY)
    assert vote.shadow == "cache" and vote.saved_ms and vote.saved_ms.low == 100
    for policy in PROFILES:
        for conditions in (
            replace(SAFE, blocked=True),
            replace(SAFE, ownership="shared"),
            replace(SAFE, capacity_bytes=0),
        ):
            fixed = run(c=C, facts=conditions, profile=policy)
            assert (
                fixed.decision.action is Action.SKIP
                and fixed.outcome.effect is Effect.NOT_ATTEMPTED
            )
            veto = model.predict(replace(QUERY, rule=fixed.decision.action.value))
            assert veto.reason == "rule_veto" and veto.replay == "skip"
        with Sparko.enable(
            object(),
            mode="adaptive",
            allow_mutation=True,
            advanced_policy="phase3",
            policy=policy,
        ) as opt:
            assert (
                not opt.report().mutation_enabled
                and opt.config.advanced_policy == "phase3"
            )
            assert (
                Project(tmp_path)
                .load(opt.config, freeze(tmp_path, positive), now_ms=NOW)
                .predict(QUERY)
                == vote
            )
    costly = tuple(replace(t, stock=t.cached, cached=t.stock) for t in positive)
    negative = restore(tmp_path, freeze(tmp_path, costly))
    assert negative.predict(QUERY).shadow == "skip"
    result = evaluate(
        negative, (replace(HELD[-1], stock=Outcome(8, 0, 0), cached=Outcome(12, 2, 0)),)
    )
    assert result["rule"]["regret_ms"] == 4 and result["replay"]["regret_ms"] == 0


def test_no_outcome_can_complete_after_cutoff(tmp_path: Path) -> None:
    # The reported cutoff allows only one millisecond after the decision.
    with pytest.raises(ValueError):
        freeze(
            tmp_path, (replace(HISTORY[0], finished_ms=HISTORY[0].before.as_of_ms + 1),)
        )


def test_optional_native_failure_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class NativeError(Exception):
        pass

    def failed(rows: tuple[Trial, ...]) -> None:
        raise NativeError("PRIVATE_SENTINEL")

    monkeypatch.setattr("sparko.prediction._train", failed)
    fallback(
        restore(tmp_path, freeze(tmp_path, method="lightgbm")), "trainer_unavailable"
    )


def test_roi_and_measured_reuse_are_distinct() -> None:
    trial = replace(HELD[0], stock=Outcome(100, 1, 1), cached=Outcome(105, 2, 2))
    assert trial.realized_roi_percent == -5
    assert replace(trial, verified_pair=False).realized_roi_percent is None
    assert QUERY.features.observed_uses == 1 and QUERY.features.future_reads == 3
    assert not replace(
        trial,
        before=replace(QUERY, features=replace(QUERY.features, observed_uses=None)),
        finished_ms=HELD[-1].finished_ms,
    ).usable
