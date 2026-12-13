"""Storage helpers.

The same transformation code runs in two modes:

* **Databricks / Unity Catalog** - pass ``catalog`` and tables are written with
  ``saveAsTable`` to ``<catalog>.<layer>.<table>`` in Delta format.
* **Local** - pass ``base_path`` and tables are written as files. Delta is used
  when the ``delta-spark`` package is configured, otherwise Parquet.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class Storage:
    base_path: str | None = None
    catalog: str | None = None
    fmt: str = "parquet"  # use "delta" on Databricks

    def _path(self, layer: str, table: str) -> str:
        return f"{self.base_path}/{layer}/{table}"

    def write(self, df: DataFrame, layer: str, table: str, mode: str = "overwrite") -> None:
        writer = df.write.format(self.fmt).mode(mode)
        if self.catalog:
            writer.saveAsTable(f"{self.catalog}.{layer}.{table}")
        else:
            writer.save(self._path(layer, table))

    def read(self, spark: SparkSession, layer: str, table: str) -> DataFrame:
        if self.catalog:
            return spark.table(f"{self.catalog}.{layer}.{table}")
        return spark.read.format(self.fmt).load(self._path(layer, table))
