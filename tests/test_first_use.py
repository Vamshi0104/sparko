import sys

import pytest

from sparko import Sparko
from sparko.__main__ import main


def test_mode_guidance() -> None:
    with pytest.raises(ValueError, match="mode.*observe.*recommend") as exc:
        Sparko.enable(object(), mode="PRIVATE_SENTINEL")
    assert "PRIVATE_SENTINEL" not in str(exc.value)


@pytest.mark.parametrize("command", ["analyze", "compare", "diagnose", "benchmark"])
def test_cli_recovery(
    command: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(
        sys, "argv", ["sparko", command, "PRIVATE_SENTINEL", "--unknown"]
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    error = capsys.readouterr().err
    assert f"sparko {command} --help" in error
    assert "PRIVATE_SENTINEL" not in error


def test_help(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["sparko", "--help"])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 0
    assert "sparko demo" in capsys.readouterr().out
