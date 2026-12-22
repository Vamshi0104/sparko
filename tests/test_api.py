import gc
import weakref
from dataclasses import FrozenInstanceError

import pytest

from sparko import Config, Sparko


class Frame:
    pass


def test_compatibility() -> None:
    session = object()
    frame = Frame()
    with Sparko.enable(session, mode="recommend", policy="balanced") as opt:
        with opt.track(frame, name="customers", expected_uses=2) as df:
            assert df is frame
        snapshot = opt.report()
        assert snapshot.scopes == 1 and snapshot.active == 0
        assert snapshot.degraded and "customers" not in snapshot.to_text()
    assert opt.report().closed and not snapshot.closed
    opt.close()
    opt.disable()
    with pytest.raises(RuntimeError), opt.track(frame):
        pytest.fail("closed")
    with pytest.raises(FrozenInstanceError):
        object.__getattribute__(snapshot, "__setattr__")("closed", True)


def test_nested_failure() -> None:
    error = LookupError("original")
    opt = Sparko.enable(object())
    with (
        pytest.raises(LookupError) as caught,
        opt,
        opt.track(Frame()),
        opt.track(Frame()),
    ):
        assert opt.report().active == 2
        raise error
    assert caught.value is error
    assert opt.report().active == 0 and opt.report().failures == 2
    assert opt.report().closed


def test_modes() -> None:
    assert Config().mode == "observe"
    for mode in ("observe", "recommend", "apply", "adaptive"):
        for policy in ("phase1", "phase3"):
            with Sparko.enable(object(), mode=mode, advanced_policy=policy) as opt:
                assert opt.config.mutation_requested == (mode == "apply")
                assert not opt.report().mutation_enabled
                assert opt.report().degraded
    assert Config(mode="adaptive", allow_mutation=True).mutation_requested


@pytest.mark.parametrize(
    "values",
    [
        {"mode": "auto"},
        {"policy": "unsafe"},
        {"advanced_policy": "phase2"},
        {"allow_mutation": 1},
        {"mode": "recommend", "allow_mutation": True},
    ],
)
def test_invalid(values: dict[str, object]) -> None:
    from typing import Any, cast

    with pytest.raises((TypeError, ValueError)):
        Sparko.enable(object(), **cast(dict[str, Any], values))


def test_duplicates_and_retention() -> None:
    spark = object()
    with Sparko.enable(spark) as first, Sparko.enable(spark) as other:
        assert first.report().decision is None
        with pytest.raises(RuntimeError), first:
            pytest.fail()
        for n in (0, -1, True):
            with pytest.raises(ValueError), first.track(Frame(), expected_uses=n):
                pytest.fail()
        frame = Frame()
        ref = weakref.ref(frame)
        with first.track(frame):
            first.disable()
            assert first.report().active == 1
        del frame
        gc.collect()
        assert ref() is None and first.report().active == 0
        assert not other.report().closed and other.report().scopes == 0
    with Sparko.enable(spark) as again:
        assert again.report().scopes == 0


def test_parallel_handles() -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2)

    def run(n: int) -> int:
        with Sparko.enable(object()) as opt:
            with opt.track(Frame()):
                barrier.wait(timeout=5)
                assert opt.report().active == 1
            for _ in range(n):
                with opt.track(Frame()):
                    pass
            return opt.report().scopes

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(run, [1, 2])) == [2, 3]


def test_frozen_config_and_consent() -> None:
    from dataclasses import fields

    cfg = Config(mode="adaptive", advanced_policy="phase3")
    for field in fields(cfg):
        with pytest.raises(FrozenInstanceError):
            setattr(cfg, field.name, None)
    with Sparko.enable(object(), mode="adaptive", allow_mutation=True) as opt:
        result = opt.report()
        assert result.config.mutation_requested and not result.mutation_enabled
        assert "SKIP" in result.to_text() and "historical" in result.to_text()
    with pytest.raises(ValueError):
        Sparko.enable(None)


def test_frozen_user_exception_is_preserved() -> None:
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class Failure(Exception):
        code: int

    error = Failure(4)
    with (
        pytest.raises(Failure) as caught,
        Sparko.enable(object()) as opt,
        opt.track(Frame()),
    ):
        raise error
    assert caught.value is error
    assert opt.report().failures == 1 and opt.report().closed
