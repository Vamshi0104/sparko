"""Offline Spark diagnostics and opt-in trusted benchmarks."""

import argparse
import json
import sys
import tokenize
from importlib.resources import as_file, files
from pathlib import Path
from typing import Any, NoReturn

from .analyzer import MAX_SOURCE, analyze
from .benchmark import WARNING, benchmark
from .eventlog import LogError, diagnose, read_application
from .reporting import Context, Run, compare, read_json, summarize
from .rules import offline


def fail(code: str, message: str, **fields: Any) -> NoReturn:
    args = sys.argv[1:]
    if "--format=json" in args or any(
        pair == ("--format", "json") for pair in zip(args, args[1:], strict=False)
    ):
        print(
            json.dumps(
                dict(
                    schema_version=1,
                    kind="sparko.error",
                    code=code,
                    message=message,
                    **fields,
                )
            )
        )
    location = f" at {fields['line']}:{fields['column']}" if fields.get("line") else ""
    print("sparko: " + message + location, file=sys.stderr)
    raise SystemExit(2)


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        command = sys.argv[1:2]
        target = "sparko"
        if command and command[0] in (
            "demo",
            "analyze",
            "benchmark",
            "diagnose",
            "compare",
        ):
            target += " " + command[0]
        fail("usage", f"Invalid arguments. Run {target} --help for accepted options.")


def source(path: Path) -> str:
    if not path.is_file():
        raise ValueError
    with path.open("rb") as stream:
        raw = stream.read(MAX_SOURCE + 1)
    if len(raw) > MAX_SOURCE:
        raise ValueError
    return raw.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")


def developer(args: argparse.Namespace) -> None:
    status = 0
    if args.command == "benchmark":
        print(WARNING, file=sys.stderr, flush=True)
        data = benchmark(
            args.path,
            execute=args.execute,
            repeat=args.repeat,
            timeout=args.timeout,
            output=args.output,
        )
        for plan in data["trials"]:
            if plan["status"] not in ("ok", "planned"):
                status = 124 if plan["status"] == "timeout" else 1
                print("Trial " + plan["status"], file=sys.stderr)
    else:
        data = analyze(
            source(args.path), hints=read_json(args.hints) if args.hints else None
        )
    if args.format == "json":
        print(json.dumps(data, sort_keys=True))
    elif args.command == "benchmark":
        print("Dry run" if data["dry_run"] else "Executed trials")
        for plan in data["trials"]:
            print(json.dumps(plan, sort_keys=True))
    else:
        for item in data["diagnostics"]:
            print(
                "{line}:{column} {rule_id} ({confidence}) {reason}. {remedy}".format(
                    **item
                )
            )
        if not data["diagnostics"]:
            print("No supported pattern found.")
        print("Modeled ranges", json.dumps(data["simulation"], sort_keys=True))
        print(*data["limitations"], sep="\n")
    if status:
        raise SystemExit(status)


def main() -> None:
    parser = Parser(
        prog="sparko",
        description=__doc__,
        epilog="Start with sparko demo for a bundled offline report. Run sparko diagnose --help for your own logs.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(required=True, dest="command")
    for command, help_text in (
        ("analyze", "Read UTF-8 Python without executing it"),
        ("benchmark", "Preview trials or run a trusted script"),
        ("diagnose", "Read local Spark event logs"),
        ("demo", "Read the bundled event log"),
        ("compare", "Compare equivalent run reports"),
    ):
        sub = commands.add_parser(
            command,
            help=help_text,
            description=WARNING if command == "benchmark" else help_text,
            allow_abbrev=False,
        )
        if command in ("analyze", "benchmark"):
            sub.add_argument("path", type=Path, metavar="JOB.py")
            sub.add_argument("--format", choices=["text", "json"], default="text")
            if command == "analyze":
                sub.add_argument(
                    "--hints",
                    type=Path,
                    help="JSON scenario with byte and millisecond intervals",
                )
            else:
                sub.add_argument(
                    "--execute",
                    action="store_true",
                    help="I trust this script and authorize its side effects",
                )
                sub.add_argument(
                    "--repeat", type=int, default=1, help="1–10 trials, default 1"
                )
                sub.add_argument(
                    "--timeout",
                    type=int,
                    default=60,
                    help="1–3600 seconds per trial, default 60",
                )
                sub.add_argument(
                    "--output",
                    type=Path,
                    help="existing parent for private trial directories",
                )
            continue
        sub.add_argument("--format", choices=["text", "json", "html"], default="text")
        if command == "compare":
            sub.add_argument("baseline", type=Path)
            sub.add_argument("optimized", type=Path)
            continue
        if command == "diagnose":
            sub.add_argument(
                "path",
                type=Path,
                help="readable local Spark event file or rolling log directory",
            )
        mode = sub.add_mutually_exclusive_group()
        mode.add_argument(
            "--rules", action="store_true", help="review stage distributions"
        )
        mode.add_argument("--report", action="store_true", help="render a run summary")
        sub.add_argument(
            "--context", type=Path, help="comparison context JSON, implies --report"
        )
    args = parser.parse_args()
    if args.command == "demo":
        with as_file(files("sparko").joinpath("shuffle.jsonl")) as fixture:
            args.path = fixture
            dispatch(args, parser)
    else:
        dispatch(args, parser)


def dispatch(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    try:
        if args.command in ("analyze", "benchmark"):
            developer(args)
        elif args.command == "compare":
            result = compare(Run.read(args.baseline), Run.read(args.optimized))
            print(
                {
                    "json": result.to_json,
                    "html": result.to_html,
                    "text": result.to_text,
                }[args.format]()
            )
        elif args.rules:
            if args.context or args.format == "html":
                fail(
                    "usage",
                    "Replace --rules with --report for HTML or comparison context.",
                )
            review = offline(read_application(args.path, samples=True))
            print(review.to_json() if args.format == "json" else review.to_text())
        elif args.report or args.context or args.format == "html":
            app = read_application(args.path, samples=True)
            ctx = Context(**read_json(args.context)) if args.context else None
            run = summarize(app.report(), review=offline(app), context=ctx)
            print(
                {"json": run.to_json, "html": run.to_html, "text": run.to_text}[
                    args.format
                ]()
            )
        else:
            report = diagnose(args.path)
            print(report.to_json() if args.format == "json" else report.to_text())
    except SyntaxError as error:
        fail(
            "syntax",
            "Invalid Python syntax. Correct the source at the indicated location.",
            line=error.lineno,
            column=error.offset,
        )
    except LogError as error:
        fail("log", str(error))
    except (
        OSError,
        ValueError,
        TypeError,
        RecursionError,
        RuntimeError,
        tokenize.TokenError,
        OverflowError,
    ):
        fail(
            "input",
            {
                "compare": "Check both readable run JSON files and use matching comparison contexts.",
                "analyze": "Check the readable UTF-8 Python file, size limit and optional hints JSON.",
                "benchmark": "Check the script, output directory and trial limits.",
            }.get(args.command, "Check the event log and optional context JSON.")
            + f" Run sparko {args.command} --help.",
        )


if __name__ == "__main__":
    main()
