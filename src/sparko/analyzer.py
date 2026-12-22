"""Spark-free source analysis. No source imports, evaluation or object introspection."""

import ast
import io
import math
import re
import tokenize
import warnings
from dataclasses import dataclass
from fractions import Fraction
from typing import Any

MAX_SOURCE = 262144
RULES = {
    "SPK001": (
        "Repeated action paths through an uncached transformation",
        "Check execution metrics and compare caching with recomputation.",
    ),
    "SPK002": (
        "One visible action on a cached result",
        "Verify downstream consumers before removing an unnecessary registration.",
    ),
    "SPK003": (
        "No visible action before release or scope end",
        "Check for an abandoned lazy cache and remove unused registration.",
    ),
    "SPK004": (
        "Cache has no visible release in this scope",
        "Confirm ownership and completion of all consumers before release.",
    ),
    "SPK005": (
        "Repeated expensive transformation on the same input",
        "Check plan equivalence and consider sharing the transformation.",
    ),
}
EXPENSIVE = {
    "join",
    "crossJoin",
    "orderBy",
    "sort",
    "sortWithinPartitions",
    "distinct",
    "dropDuplicates",
    "repartition",
    "agg",
    "rollup",
    "cube",
    "groupBy",
    "groupby",
}
TRANSFORMS = EXPENSIVE | {
    "select",
    "selectExpr",
    "filter",
    "where",
    "withColumn",
    "withColumnRenamed",
    "alias",
    "drop",
    "limit",
    "union",
    "unionByName",
    "coalesce",
    "sample",
    "fillna",
    "dropna",
    "toDF",
}
ACTIONS = {
    "count",
    "collect",
    "show",
    "take",
    "head",
    "first",
    "toPandas",
    "foreach",
    "foreachPartition",
    "tail",
    "isEmpty",
}
FILES = {"csv", "json", "parquet", "orc", "text", "table", "load"}
GROUPS = {"groupBy", "groupby", "rollup", "cube"}


def simulate(hints: dict[str, Any]) -> dict[str, Any]:
    """Closed integer intervals. Missing costs are never silently set to zero."""
    keys = {
        "schema_bytes",
        "rows",
        "size_bytes",
        "future_reads",
        "recompute_ms",
        "cached_read_ms",
        "fill_ms",
        "other_ms",
    }
    if type(hints) is not dict or hints.keys() - keys:
        raise ValueError("invalid hints")

    def valid(n: Any) -> bool:
        return type(n) is int and 0 <= n <= 10**15

    def interval(v: Any) -> list[int]:
        if type(v) is not list or len(v) != 2 or not all(map(valid, v)) or v[0] > v[1]:
            raise ValueError("invalid range")
        return v

    ranges = {
        k: interval(v)
        for k, v in hints.items()
        if k not in {"schema_bytes", "future_reads"}
    }
    memory = ranges.get("size_bytes")
    if "schema_bytes" in hints:
        schema = hints["schema_bytes"]
        if type(schema) is not list or not 1 <= len(schema) <= 1024:
            raise ValueError("invalid schema")
        widths = [interval(w) for w in schema]
        if "rows" in ranges:
            estimate = [ranges["rows"][i] * sum(w[i] for w in widths) for i in (0, 1)]
            if memory and (memory[0] > estimate[1] or memory[1] < estimate[0]):
                raise ValueError("inconsistent size")
            memory = memory or estimate
    n = hints.get("future_reads")
    if "future_reads" in hints and (n is None or not valid(n) or n > 10**9):
        raise ValueError("invalid reads")
    result: dict[str, Any] = {
        "kind": "modeled",
        "memory_bytes": memory,
        "recomputation_ms": None,
        "net_ms": None,
        "roi_percent": None,
    }
    if n is not None and "recompute_ms" in ranges:
        base = [n * x for x in ranges["recompute_ms"]]
        result["recomputation_ms"] = base
        if {"cached_read_ms", "fill_ms", "other_ms"} <= ranges.keys():
            cost = [
                n * ranges["cached_read_ms"][i]
                + ranges["fill_ms"][i]
                + ranges["other_ms"][i]
                for i in (0, 1)
            ]
            low, high = base[0] - cost[1], base[1] - cost[0]
            result["net_ms"] = [low, high]
            if base[0] > 0:
                lower = (low * 10000 // base[0]) / 100
                upper = -((-high * 10000) // base[1]) / 100
                # At large magnitudes one float step can exceed a hundredth.
                if Fraction(str(lower)) > Fraction(low * 100, base[0]):
                    lower = math.nextafter(lower, -math.inf)
                if Fraction(str(upper)) < Fraction(high * 100, base[1]):
                    upper = math.nextafter(upper, math.inf)
                result["roi_percent"] = [lower, upper]
    return result


@dataclass(eq=False)
class _Frame:
    origin: ast.Attribute | None = None
    parents: tuple["_Frame", ...] = ()
    cached: ast.Attribute | None = None
    uses: int = 0
    unknown: bool = False
    signature: tuple[tuple["_Frame", ...], str] | None = None


class _Flow:
    def __init__(self, env: dict[str, _Frame | str], emit: Any) -> None:
        self.env = env
        self.emit = emit
        self.frames: list[_Frame] = []
        self.transforms: dict[tuple[tuple[_Frame, ...], str], _Frame] = {}
        self.conditional = False
        self.loop: set[_Frame] = set()
        self.steps = 0

    def frame(
        self, origin: ast.Attribute | None = None, parents: tuple[_Frame, ...] = ()
    ) -> _Frame:
        f = _Frame(origin, parents)
        self.frames.append(f)
        return f

    def finish(self, f: _Frame, release: bool = False) -> None:
        if f.cached and not f.unknown:
            rule = (
                "SPK003"
                if not f.uses
                else "SPK002"
                if f.uses == 1
                else None
                if release
                else "SPK004"
            )
            if rule:
                self.emit(rule, f.cached, f.uses, self.conditional)
        f.cached = None
        f.uses = 0

    def action(self, f: _Frame, at: ast.Attribute) -> None:
        todo = [f]
        seen: set[_Frame] = set()
        while todo:
            current = todo.pop()
            if current in seen or current.unknown:
                continue
            self.steps += 1
            if self.steps > 100000:
                raise ValueError("analysis limit")
            seen.add(current)
            old = current.uses
            current.uses += 2 if current in self.loop else 1
            if current.cached:
                if old:
                    continue
            elif current.origin:
                if old < 2 <= current.uses:
                    self.emit("SPK001", at, current.uses, self.conditional)
                if current.signature and not old:
                    prior = self.transforms.setdefault(current.signature, current)
                    if prior is not current and not prior.unknown and not prior.cached:
                        self.emit("SPK005", current.origin, 2, self.conditional)
            todo.extend(current.parents)

    @staticmethod
    def opaque(frame: _Frame) -> None:
        # Passing a lazy descendant out of scope can also consume its ancestors.
        todo = [frame]
        while todo:
            f = todo.pop()
            if not f.unknown:
                f.unknown = True
                todo.extend(f.parents)

    def escape(self, node: ast.AST) -> None:
        for sub in ast.walk(node):
            if isinstance(sub, ast.Name):
                obj = self.env.get(sub.id)
                if isinstance(obj, _Frame):
                    self.opaque(obj)
                if isinstance(sub.ctx, (ast.Store, ast.Del)):
                    self.env.pop(sub.id, None)

    def value(self, node: ast.AST) -> _Frame | str | None:
        if isinstance(node, ast.Name):
            return self.env.get(node.id)
        if isinstance(node, ast.Attribute):
            obj = self.value(node.value)
            if obj == "session" and node.attr == "read":
                return "reader"
            if obj == "class" and node.attr == "builder":
                return "builder"
            return None
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"eval", "exec", "globals", "locals"}
        ):
            for known in self.env.values():
                if isinstance(known, _Frame):
                    self.opaque(known)
            self.env.clear()
            return None
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            # Arguments run before the opaque callee. Escape any resulting lazy frame.
            for arg in [*node.args, *(kw.value for kw in node.keywords)]:
                result = self.value(arg)
                if isinstance(result, _Frame):
                    self.opaque(result)
            return None
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
            self.escape(node)
            return None
        method = node.func
        name = method.attr
        receiver = method.value
        cursor = receiver
        while (
            isinstance(cursor, ast.Call)
            and isinstance(cursor.func, ast.Attribute)
            and cursor.func.attr
            in {
                "mode",
                "option",
                "options",
                "format",
                "partitionBy",
                "bucketBy",
                "sortBy",
            }
        ):
            cursor = cursor.func.value
        writer = isinstance(cursor, ast.Attribute) and cursor.attr == "write"
        if writer:
            receiver = cursor
        obj = self.value(
            receiver.value
            if writer and isinstance(receiver, ast.Attribute)
            else receiver
        )
        if obj == "builder":
            if name in {"appName", "master", "config", "enableHiveSupport"}:
                return obj
            if name == "getOrCreate":
                return "session"
        if obj == "reader":
            if name in FILES:
                return self.frame(method)
            if name in {"format", "schema", "option", "options"}:
                return obj
        if obj == "session" and name in {"table", "sql", "range", "createDataFrame"}:
            return self.frame(None if name == "range" else method)
        if isinstance(obj, _Frame):
            if writer:
                if name in FILES | {"save", "saveAsTable", "insertInto"}:
                    self.action(obj, method)
                    return None
            elif name in {"cache", "persist", "unpersist"}:
                if name == "unpersist":
                    self.finish(obj, True)
                elif not obj.cached:
                    obj.cached = method
                    obj.uses = 0
                return obj
            elif (
                obj.origin
                and obj.origin.attr in GROUPS
                and name in {"count", "sum", "avg", "mean", "max", "min", "agg"}
            ):
                return self.frame(method, (obj,))
            elif name in ACTIONS:
                self.action(obj, method)
                return None
            elif name in TRANSFORMS:
                parents: tuple[_Frame, ...] = (obj,)
                if name in {"join", "crossJoin", "union", "unionByName"}:
                    other = (
                        node.args[0]
                        if node.args
                        else next(
                            (kw.value for kw in node.keywords if kw.arg == "other"),
                            None,
                        )
                    )
                    if other is not None:
                        right = self.value(other)
                        if isinstance(right, _Frame):
                            parents += (right,)
                derived = self.frame(method, parents)
                args = node.args[len(parents) - 1 :]
                if (
                    name in EXPENSIVE
                    and all(isinstance(x, ast.Constant) for x in args)
                    and not node.keywords
                ):
                    derived.signature = (
                        parents,
                        name + ast.dump(ast.Tuple(elts=args, ctx=ast.Load())),
                    )
                return derived
        self.escape(node)
        return None

    def bind(self, name: str, value: _Frame | str | None) -> None:
        if value is None:
            self.env.pop(name, None)
        else:
            self.env[name] = value

    def branch(
        self, body: list[ast.stmt], loop: bool = False, target: ast.expr | None = None
    ) -> None:
        if not body:
            return
        # Disjoint paths get separate state. Never sum uses across alternatives.
        branch = _Flow(self.env.copy(), self.emit)
        branch.conditional = True
        clones: dict[_Frame, _Frame] = {}
        for k, v in self.env.items():
            if isinstance(v, _Frame):
                if v not in clones:
                    clones[v] = _Frame(
                        v.origin, cached=v.cached, uses=v.uses, unknown=v.unknown
                    )
                branch.env[k] = clones[v]
        if loop:
            branch.loop = set(clones.values())
        if target:
            branch.escape(target)
        branch.block(body)
        for f in branch.frames:
            branch.finish(f)

    def block(self, body: list[ast.stmt]) -> bool:
        """Return true when control cannot fall through this block."""
        for stmt in body:
            if isinstance(stmt, ast.ImportFrom):
                for a in stmt.names:
                    self.bind(
                        a.asname or a.name,
                        {"SparkSession": "class", "DataFrame": "dataframe_type"}.get(
                            a.name
                        )
                        if stmt.module == "pyspark.sql" and not stmt.level
                        else None,
                    )
            elif isinstance(stmt, ast.Import):
                for a in stmt.names:
                    self.bind(a.asname or a.name.split(".")[0], None)
            elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                self.bind(stmt.name, None)
                child = _Flow(
                    {k: v for k, v in self.env.items() if isinstance(v, str)}, self.emit
                )
                args = stmt.args
                parameters: set[str] = set()
                for arg in [
                    *args.posonlyargs,
                    *args.args,
                    *args.kwonlyargs,
                    args.vararg,
                    args.kwarg,
                ]:
                    if arg:
                        parameters.add(arg.arg)
                        typ = (
                            self.env.get(arg.annotation.id)
                            if isinstance(arg.annotation, ast.Name)
                            else None
                        )
                        child.bind(
                            arg.arg,
                            child.frame()
                            if typ == "dataframe_type"
                            else "session"
                            if typ == "class"
                            else None,
                        )
                for ref in ast.walk(stmt):
                    if (
                        isinstance(ref, ast.Name)
                        and isinstance(ref.ctx, ast.Load)
                        and ref.id not in parameters
                    ):
                        outer = self.env.get(ref.id)
                        if isinstance(outer, _Frame):
                            self.opaque(outer)
                child.block(stmt.body)
                for f in child.frames:
                    child.finish(f)
            elif isinstance(stmt, (ast.Assign, ast.AnnAssign)):
                targets = (
                    stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
                )
                value = self.value(stmt.value) if stmt.value else None
                for t in targets:
                    if isinstance(t, ast.Name):
                        self.bind(t.id, value)
                    else:
                        if isinstance(value, _Frame):
                            self.opaque(value)
                        self.escape(t)
            elif isinstance(stmt, ast.Return):
                if stmt.value:
                    returned = self.value(stmt.value)
                    if isinstance(returned, _Frame):
                        self.opaque(returned)
                return True
            elif isinstance(stmt, ast.Expr):
                self.value(stmt.value)
            elif isinstance(stmt, (ast.If, ast.For, ast.While)):
                if isinstance(stmt, (ast.If, ast.While)) and isinstance(
                    stmt.test, ast.Constant
                ):
                    if not stmt.test.value:
                        if self.block(stmt.orelse):
                            return True
                        continue
                    if isinstance(stmt, ast.If):
                        if self.block(stmt.body):
                            return True
                        continue
                loop = isinstance(stmt, (ast.For, ast.While))
                skip = False
                if isinstance(stmt, ast.For) and isinstance(stmt.iter, ast.Call):
                    it = stmt.iter
                    if (
                        isinstance(it.func, ast.Name)
                        and it.func.id == "range"
                        and len(it.args) == 1
                        and isinstance(it.args[0], ast.Constant)
                        and type(it.args[0].value) is int
                    ):
                        skip = it.args[0].value == 0
                        loop = it.args[0].value > 1
                if skip:
                    if self.block(stmt.orelse):
                        return True
                    continue
                self.branch(
                    stmt.body,
                    loop,
                    stmt.target if isinstance(stmt, ast.For) else None,
                )
                self.branch(stmt.orelse)
                self.escape(stmt)
            else:
                if isinstance(stmt, ast.ClassDef):
                    self.bind(stmt.name, None)
                self.escape(stmt)
                if isinstance(stmt, (ast.Return, ast.Raise, ast.Break, ast.Continue)):
                    return True
        return False


def analyze(source: str, *, hints: dict[str, Any] | None = None) -> dict[str, Any]:
    if type(source) is not str or len(source.encode()) > MAX_SOURCE:
        raise ValueError("source limit")
    source = source.replace("\r\n", "\n").replace("\r", "\n")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        tree = ast.parse(source)
    if sum(1 for _ in ast.walk(tree)) > 20000:
        raise ValueError("tree limit")
    lines = source.split("\n")
    ignored: set[tuple[int, str]] = set()
    for tok in tokenize.generate_tokens(io.StringIO(source).readline):
        if tok.type == tokenize.COMMENT and (
            match := re.fullmatch(
                r"#\s*sparko:\s*ignore\[(SPK00[1-5])\]\s*", tok.string
            )
        ):
            ignored.add((tok.start[0], match[1]))
    diagnostics: list[dict[str, Any]] = []
    seen: set[tuple[str, int, int]] = set()

    def emit(rule: str, site: ast.Attribute, uses: int, conditional: bool) -> None:
        line = site.end_lineno or site.lineno
        prefix = lines[line - 1].encode()[: site.end_col_offset].decode()
        column = len(prefix) - len(site.attr) + 1
        key = rule, line, column
        if key in seen or (line, rule) in ignored:
            return
        seen.add(key)
        reason, remedy = RULES[rule]
        diagnostics.append(
            {
                "rule_id": rule,
                "line": line,
                "column": column,
                "end_column": column + len(site.attr),
                "confidence": "low" if conditional else "medium",
                "reason": reason,
                "remedy": remedy,
                "possible_actions": uses,
            }
        )

    flow = _Flow(
        {"spark": "session", "SparkSession": "class", "DataFrame": "dataframe_type"},
        emit,
    )
    flow.block(tree.body)
    for f in flow.frames:
        flow.finish(f)
    diagnostics.sort(key=lambda x: (x["line"], x["column"], x["rule_id"]))
    return {
        "kind": "sparko.analysis",
        "schema_version": 1,
        "column_unit": "unicode_codepoint_1_based",
        "diagnostics": diagnostics,
        "simulation": simulate(hints if hints is not None else {}),
        "limitations": [
            "Static paths only. Runtime reuse, ownership and savings are unknown.",
            "Ranges model explicit hints for one scenario. No runtime window or measurements.",
        ],
    }
