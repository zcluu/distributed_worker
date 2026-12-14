from __future__ import annotations

from pathlib import Path

from pytest import CaptureFixture, MonkeyPatch

from distributed_worker.tui.cli import build_parser, main


def test_parser_accepts_consistent_short_options() -> None:
    args = build_parser().parse_args(["-r", "/shared/queue", "-i", "0.5"])

    assert args.root == "/shared/queue"
    assert args.interval == 0.5


def test_main_requires_shared_root(
    monkeypatch: MonkeyPatch,
    capsys: CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("DW_ROOT", raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))

    assert main([]) == 2
    assert "set DW_ROOT" in capsys.readouterr().err
