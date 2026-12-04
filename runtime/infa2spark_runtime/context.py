"""Run context used by every generated notebook.

The generated code never contains hostnames, passwords or platform calls. It
asks the run context to read and write by *connection name* (the IICS
connection id from the export), and the context resolves that name through
``config/<env>.yaml``.

* :class:`DatabricksRunContext` - real runs on Databricks.
* :class:`LocalRunContext`      - tests: reads come from in-memory DataFrames,
  writes are captured instead of going to a database.
"""
from __future__ import annotations

import datetime as _dt
import logging
import uuid
from typing import Any, Optional

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("infa2spark")

WRITE_MODES = ("truncate_insert", "append")


class ConfigError(Exception):
    pass


class RunContext:
    """Behaviour shared by all run contexts."""

    def __init__(self, pipeline: str, spark: SparkSession, params: Optional[dict] = None,
                 run_ts: Optional[_dt.datetime] = None, settings: Optional[dict] = None):
        self.pipeline = pipeline
        self.spark = spark
        self.params = dict(params or {})
        # One timestamp per run: used for SYSDATE / SESSSTARTTIME.
        self.run_ts = (run_ts or _dt.datetime.now()).replace(microsecond=0)
        self.run_id = uuid.uuid4().hex[:12]
        self.settings = {"cache_reused_frames": True, "count_rows": True, **(settings or {})}
        self.row_counts: dict[str, int] = {}
        self.log(f"Run {self.run_id} of {pipeline} started; run timestamp {self.run_ts}")

    # ---------------------------------------------------------------- helpers for generated code
    def log(self, message: str) -> None:
        print(f"[infa2spark] {message}")
        log.info(message)

    def param(self, name: str, default: Any = None) -> Any:
        """Value of a $$PARAMETER."""
        if name in self.params:
            return self.params[name]
        if default is not None:
            return default
        raise ConfigError(f"Parameter $${name} is not set for this run")

    def reuse(self, df: DataFrame) -> DataFrame:
        """Mark a DataFrame read by more than one branch, so its source is read only once."""
        if not self.settings.get("cache_reused_frames", True):
            return df
        try:
            return df.cache()
        except Exception as exc:  # e.g. compute types where caching is not available
            self.log(f"Caching not available ({exc.__class__.__name__}); the source may be read more than once")
            return df

    def write(self, df: DataFrame, connection: str, obj: str, mode: str) -> None:
        if mode not in WRITE_MODES:
            raise ValueError(f"Unknown write mode {mode!r}; expected one of {WRITE_MODES}")
        if self.settings.get("count_rows", True):
            n = df.count()
            self.row_counts[obj] = self.row_counts.get(obj, 0) + n
            self.log(f"Writing {n} rows to {obj} ({mode})")
        self._write(df, connection, obj, mode)

    def finish(self) -> dict[str, int]:
        self.log(f"Run {self.run_id} finished. Rows written: {self.row_counts}")
        return dict(self.row_counts)

    # ---------------------------------------------------------------- implemented by subclasses
    def read(self, connection: str, obj: str) -> DataFrame:
        raise NotImplementedError

    def _write(self, df: DataFrame, connection: str, obj: str, mode: str) -> None:
        raise NotImplementedError


class DatabricksRunContext(RunContext):
    """Resolves connection names from a YAML config and uses Databricks secrets."""

    def __init__(self, pipeline: str, spark: SparkSession, config: dict, dbutils: Any = None,
                 params: Optional[dict] = None):
        self.config = config
        self.dbutils = dbutils
        merged = {**(config.get("params") or {}), **(params or {})}
        super().__init__(pipeline, spark, merged, settings=config.get("runtime") or {})

    @classmethod
    def from_config(cls, path: str, pipeline: str, spark: SparkSession, dbutils: Any = None,
                    params: Optional[dict] = None) -> "DatabricksRunContext":
        import yaml
        with open(path, encoding="utf-8") as fh:
            config = yaml.safe_load(fh) or {}
        return cls(pipeline, spark, config, dbutils, params)

    # ---------------------------------------------------------------- config helpers
    def connection(self, name: str) -> dict:
        conns = self.config.get("connections") or {}
        if name not in conns:
            raise ConfigError(f"Connection {name!r} is not defined in the config file")
        conn = dict(conns[name])
        conn.setdefault("type", "")
        for key, value in conn.items():
            if isinstance(value, str) and value.startswith("<") and value.endswith(">"):
                raise ConfigError(f"Connection {name!r}: '{key}' is still a placeholder ({value}); fill it in the config file")
        return conn

    def secret(self, key: str, scope: Optional[str] = None) -> str:
        scope = scope or self.config.get("secret_scope")
        if self.dbutils is None:
            raise ConfigError("dbutils is not available, so secrets cannot be read")
        if not scope:
            raise ConfigError("secret_scope is not set in the config file")
        return self.dbutils.secrets.get(scope=scope, key=key)

    def _table_name(self, conn: dict, obj: str) -> str:
        schema_map = conn.get("schema_map") or {}
        parts = obj.split(".")
        if len(parts) == 2 and parts[0] in schema_map:
            parts[0] = schema_map[parts[0]]
        name = ".".join(parts)
        catalog = conn.get("catalog")
        return f"{catalog}.{name}" if catalog and len(parts) == 2 else name

    def _jdbc_options(self, conn: dict) -> dict:
        opts = {
            "url": conn["url"],
            "driver": conn.get("driver", "oracle.jdbc.OracleDriver"),
            "user": self.secret(conn["user_secret"]) if conn.get("user_secret") else conn.get("user", ""),
            "password": self.secret(conn["password_secret"]) if conn.get("password_secret") else "",
        }
        opts.update({k: str(v) for k, v in (conn.get("options") or {}).items()})
        return opts

    # ---------------------------------------------------------------- read / write
    def read(self, connection: str, obj: str) -> DataFrame:
        conn = self.connection(connection)
        kind = conn["type"]
        if kind == "delta":
            table = self._table_name(conn, obj)
            self.log(f"Reading table {table}")
            return self.spark.read.table(table)
        if kind in ("oracle_jdbc", "jdbc"):
            self.log(f"Reading {obj} over JDBC")
            return self.spark.read.format("jdbc").options(**self._jdbc_options(conn)).option("dbtable", obj).load()
        raise ConfigError(f"Connection {connection!r}: unsupported type {kind!r}")

    def _write(self, df: DataFrame, connection: str, obj: str, mode: str) -> None:
        conn = self.connection(connection)
        kind = conn["type"]
        if kind == "delta":
            table = self._table_name(conn, obj)
            df.write.mode("overwrite" if mode == "truncate_insert" else "append").saveAsTable(table)
            return
        if kind in ("oracle_jdbc", "jdbc"):
            writer = df.write.format("jdbc").options(**self._jdbc_options(conn)).option("dbtable", obj)
            if mode == "truncate_insert":
                # TRUNCATE keeps the Oracle table definition, grants and indexes.
                writer.option("truncate", "true").mode("overwrite").save()
            else:
                writer.mode("append").save()
            return
        raise ConfigError(f"Connection {connection!r}: unsupported type {kind!r}")


class LocalRunContext(RunContext):
    """For tests: in-memory inputs, captured outputs."""

    def __init__(self, spark: SparkSession, tables: dict[str, DataFrame], pipeline: str = "test",
                 params: Optional[dict] = None, run_ts: Optional[_dt.datetime] = None):
        super().__init__(pipeline, spark, params, run_ts=run_ts, settings={"cache_reused_frames": False})
        self.tables = {k.lower(): v for k, v in tables.items()}
        self.written: dict[str, DataFrame] = {}
        self.write_modes: dict[str, str] = {}

    def read(self, connection: str, obj: str) -> DataFrame:
        key = obj.lower()
        if key not in self.tables:
            raise KeyError(f"Test data for {obj!r} (connection {connection}) was not provided")
        return self.tables[key]

    def _write(self, df: DataFrame, connection: str, obj: str, mode: str) -> None:
        if mode == "append" and obj in self.written:
            self.written[obj] = self.written[obj].unionByName(df)
        else:
            self.written[obj] = df
        self.write_modes[obj] = mode
