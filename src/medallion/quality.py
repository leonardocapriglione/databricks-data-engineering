"""Lightweight data quality checks executed between layers."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str = ""


def not_empty(df: DataFrame, name: str) -> CheckResult:
    n = df.count()
    return CheckResult(f"{name}: not_empty", n > 0, f"rows={n}")


def no_nulls(df: DataFrame, columns: list[str], name: str) -> CheckResult:
    bad = df.filter(" OR ".join(f"{c} IS NULL" for c in columns)).count()
    return CheckResult(f"{name}: no_nulls({','.join(columns)})", bad == 0, f"null_rows={bad}")


def unique_key(df: DataFrame, key: str, name: str) -> CheckResult:
    dupes = df.groupBy(key).count().filter("count > 1").count()
    return CheckResult(f"{name}: unique({key})", dupes == 0, f"duplicate_keys={dupes}")


def non_negative(df: DataFrame, column: str, name: str) -> CheckResult:
    bad = df.filter(F.col(column) < 0).count()
    return CheckResult(f"{name}: non_negative({column})", bad == 0, f"negative_rows={bad}")


def assert_all(results: list[CheckResult]) -> None:
    for r in results:
        print(f"[{'PASS' if r.passed else 'FAIL'}] {r.name} ({r.detail})")
    failed = [r for r in results if not r.passed]
    if failed:
        raise AssertionError(f"{len(failed)} data quality check(s) failed")
