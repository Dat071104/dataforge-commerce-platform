"""PostgreSQL-at-scale measurements and pure EXPLAIN result helpers."""

from __future__ import annotations

import hashlib
import json
import statistics
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any


def median_min_max(samples: Sequence[float]) -> dict[str, float]:
    """Summarize measured values without discarding the spread."""
    if not samples:
        raise ValueError("at least one measurement is required")
    values = [float(value) for value in samples]
    return {
        "median": float(statistics.median(values)),
        "min": min(values),
        "max": max(values),
    }


def _plan_nodes(root: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [root]
    children = root.get("Plans", [])
    if isinstance(children, list):
        for child in children:
            if isinstance(child, dict):
                nodes.extend(_plan_nodes(child))
    return nodes


def parse_explain_json(
    raw: str | list[Any] | dict[str, Any], *, partition_prefix: str = "fct_order_item_"
) -> dict[str, Any]:
    """Extract timings, buffer counts, top nodes, and scanned partition names."""
    value: Any = json.loads(raw) if isinstance(raw, str) else raw
    if isinstance(value, list):
        if len(value) != 1 or not isinstance(value[0], dict):
            raise ValueError("EXPLAIN JSON must contain one plan result object")
        result = value[0]
    elif isinstance(value, dict):
        result = value
    else:
        raise ValueError("EXPLAIN JSON must be an object or one-item list")
    root = result.get("Plan")
    if not isinstance(root, dict) or not isinstance(root.get("Node Type"), str):
        raise ValueError("EXPLAIN JSON result is missing its Plan node")
    nodes = _plan_nodes(root)
    relation_names = sorted({
        str(node["Relation Name"])
        for node in nodes
        if isinstance(node.get("Relation Name"), str)
        and str(node["Relation Name"]).startswith(partition_prefix)
    })
    top_nodes = [str(root["Node Type"])]
    children = root.get("Plans", [])
    if isinstance(children, list):
        top_nodes.extend(
            str(child["Node Type"])
            for child in children[:2]
            if isinstance(child, dict) and isinstance(child.get("Node Type"), str)
        )
    return {
        "execution_time_ms": float(result["Execution Time"]),
        "planning_time_ms": float(result["Planning Time"]),
        "top_plan_node_types": top_nodes,
        "shared_hit_blocks": int(root.get("Shared Hit Blocks", 0)),
        "shared_read_blocks": int(root.get("Shared Read Blocks", 0)),
        "partitions_planned": relation_names,
        "partitions_executed": sorted({
            str(node["Relation Name"]) for node in nodes
            if isinstance(node.get("Relation Name"), str)
            and str(node["Relation Name"]).startswith(partition_prefix)
            and float(node.get("Actual Loops", 0)) > 0
        }),
        "subplans_removed": sum(int(node.get("Subplans Removed", 0)) for node in nodes),
    }


def result_sha256(rows: Iterable[Sequence[object]]) -> str:
    """Hash a result as an order-independent multiset, preserving duplicate rows."""
    encoded_rows = sorted(
        json.dumps(list(row), ensure_ascii=False, sort_keys=True,
                   separators=(",", ":"), default=str)
        for row in rows
    )
    payload = "\n".join(encoded_rows).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def timeout_record(query: str, state: str, timeout_seconds: int = 900) -> dict[str, object]:
    """Represent a timed-out query as strictly greater than the timeout limit."""
    if timeout_seconds < 1:
        raise ValueError("timeout_seconds must be positive")
    return {
        "query": query,
        "state": state,
        "timed_out": True,
        "execution_time_seconds": f">{timeout_seconds} s",
        "timeout_seconds": timeout_seconds,
    }


ROOT = Path(__file__).resolve().parents[1]
ANALYSIS_DIR = ROOT / "sql" / "analysis"
PERFORMANCE_DIR = ROOT / "sql" / "performance" / "m2"
MART_SQL = ROOT / "sql" / "build" / "010_marts.sql"
CHECK_SQL = ROOT / "sql" / "checks" / "001_checks.sql"
NOT_APPLICABLE_CHECKS = {
    "missing_snapshot_audit_source",
    "snapshot_audit_row_count_mismatch",
    "negative_snapshot_audit_counts",
}


def _database_dsn(database: str) -> str:
    if database == "dataforge":
        raise ValueError("refusing to connect to the protected dataforge database")
    from psycopg.conninfo import make_conninfo

    from dataforge.settings import database_url

    return make_conninfo(database_url(), dbname=database, connect_timeout=5)


def inspect_server(database: str) -> dict[str, str]:
    """Read server version and relevant settings without changing configuration."""
    import psycopg

    dsn = _database_dsn(database)
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT version(), current_setting('shared_buffers'), "
                "current_setting('work_mem'), current_setting('effective_cache_size'), "
                "current_setting('max_parallel_workers_per_gather'), current_setting('jit')"
            )
            row = cursor.fetchone()
    if row is None:
        raise RuntimeError("PostgreSQL server settings query returned no row")
    keys = (
        "version", "shared_buffers", "work_mem", "effective_cache_size",
        "max_parallel_workers_per_gather", "jit",
    )
    return {key: str(value) for key, value in zip(keys, row)}


def build_marts(database: str) -> dict[str, Any]:
    """Build the existing marts and run checks, flagging direct-load audit gaps."""
    import psycopg

    dsn = _database_dsn(database)
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET statement_timeout = '15min'")
            started = time.perf_counter()
            cursor.execute(MART_SQL.read_text(encoding="utf-8"))
            mart_seconds = time.perf_counter() - started
            cursor.execute(CHECK_SQL.read_text(encoding="utf-8"))
            checks: list[dict[str, Any]] = [
                {"name": str(name), "failures": int(failures)}
                for name, failures in cursor.fetchall()
            ]
    return {
        "mart_build_seconds": round(mart_seconds, 3),
        "checks": checks,
        "applicable_failures": [
            check for check in checks
            if check["failures"] > 0 and check["name"] not in NOT_APPLICABLE_CHECKS
        ],
        "not_applicable": [
            {
                "name": name,
                "reason": "direct COPY load does not write audit.load_runs rows; db-load audit check omitted",
            }
            for name in sorted(NOT_APPLICABLE_CHECKS)
        ],
    }


def _query_sql(path: Path) -> str:
    source = path.read_text(encoding="utf-8")
    lines = source.splitlines()
    index = 0
    while index < len(lines) and (not lines[index].strip() or lines[index].lstrip().startswith("--")):
        index += 1
    if path.name == "q10_explain_performance.sql":
        if index >= len(lines) or not lines[index].lstrip().upper().startswith("EXPLAIN"):
            raise ValueError("q10 query file lost its EXPLAIN wrapper")
        lines.pop(index)
    statement = "\n".join(lines).strip()
    if statement.endswith(";"):
        statement = statement[:-1]
    return statement


def _explain_once(
    connection: Any,
    query_name: str,
    state: str,
    statement: str,
    plan_path: Path,
    run_label: str,
) -> dict[str, Any]:
    import psycopg

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement
            )
            raw = cursor.fetchone()[0]
    except psycopg.errors.QueryCanceled:
        record = timeout_record(query_name, state)
        record["timed_out"] = True
        record["execution_time_ms"] = None
        record["planning_time_ms"] = None
        record["top_plan_node_types"] = []
        record["shared_hit_blocks"] = None
        record["shared_read_blocks"] = None
        record["partitions_planned"] = []
        record["partitions_executed"] = []
        record["subplans_removed"] = 0
        plan_path.parent.mkdir(parents=True, exist_ok=True)
        plan_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
        return record
    parsed = parse_explain_json(raw)
    parsed["timed_out"] = False
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    plan_path.write_text(json.dumps(raw, indent=2, default=str) + "\n", encoding="utf-8")
    return parsed


def _query_result_hash(connection: Any, query_name: str, statement: str) -> tuple[str | None, int, bool]:
    import psycopg

    try:
        with connection.cursor() as cursor:
            cursor.execute(statement)
            rows = cursor.fetchall()
    except psycopg.errors.QueryCanceled:
        return None, 0, True
    return result_sha256(rows), len(rows), False


def _save_checkpoint(path: Path, value: dict[str, Any]) -> None:
    """Publish complete JSON atomically so interruption preserves the last receipt."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def _measure_state(
    connection: Any,
    state: str,
    statements: dict[str, str],
    warmups: int,
    measured_runs: int,
    plan_root: Path,
    expected_hashes: dict[str, str] | None,
    initial_warmups: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    checkpoint_dir = plan_root / state
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    summaries: dict[str, Any] = {}
    result_hashes: dict[str, str | None] = {}
    for query_name, statement in statements.items():
        result_hash, result_rows, result_timeout = _query_result_hash(
            connection, query_name, statement
        )
        if result_timeout or result_hash is None:
            failure = {"state": state, "query": query_name, "result_timeout": True,
                       "result_sha256": None, "status": "UNVERIFIED"}
            failure_path = plan_root / state / f"{query_name}_result_timeout.json"
            failure_path.parent.mkdir(parents=True, exist_ok=True)
            failure_path.write_text(json.dumps(failure, indent=2) + "\n", encoding="utf-8")
            raise ValueError(f"{state}/{query_name}: result hash timeout; correctness UNVERIFIED")
        if expected_hashes is not None and (expected_hashes[query_name] is None or result_hash != expected_hashes[query_name]):
            raise ValueError(f"{state}/{query_name}: result hash differs from V0")
        if query_name == "q10b_v2_window" and result_rows == 0:
            raise ValueError("q10b must return nonempty results on the v2 window")
        result_hashes[query_name] = result_hash
        _save_checkpoint(checkpoint_dir / f"{query_name}_correctness.json", {
            "state": state, "query": query_name, "result_sha256": result_hash,
            "result_rows": result_rows, "matches_v0": expected_hashes is not None,
        })
        plans: list[dict[str, Any]] = []
        remaining_warmups = warmups
        if initial_warmups and query_name in initial_warmups:
            plans.append(initial_warmups[query_name])
            remaining_warmups -= 1
        for index in range(max(remaining_warmups, 0)):
            plans.append(_explain_once(
                connection, query_name, state, statement,
                plan_root / state / f"{query_name}_warmup_{index + 1}.json",
                "warmup",
            ))
        runs = [
            _explain_once(
                connection,
                query_name,
                state,
                statement,
                plan_root / state / f"{query_name}_run_{index + 1}.json",
                "measured",
            )
            for index in range(measured_runs)
        ]
        complete = [record for record in runs if not record.get("timed_out")]
        censored = len(complete) != len(runs)
        execution = [float(record["execution_time_ms"]) for record in complete]
        planning = [float(record["planning_time_ms"]) for record in complete]
        hit = [float(record["shared_hit_blocks"]) for record in complete]
        read = [float(record["shared_read_blocks"]) for record in complete]
        node_counts = Counter(
            node
            for record in runs
            for node in record.get("top_plan_node_types", [])
        )
        partitions = sorted({
            partition
            for record in runs
            for partition in record.get("partitions_executed", [])
        })
        summaries[query_name] = {
            "result_sha256": result_hash,
            "result_rows": result_rows,
            "result_timeout": result_timeout,
            "execution_time_ms": None if censored else median_min_max(execution),
            "execution_time_display": ">900 s (censored sample; exact median unavailable)" if censored else None,
            "planning_time_ms": None if censored else median_min_max(planning),
            "shared_hit_blocks": None if censored else median_min_max(hit),
            "shared_read_blocks": None if censored else median_min_max(read),
            "top_plan_node_types": [node for node, _ in node_counts.most_common(3)],
            "partitions_executed": partitions,
            "partitions_planned": sorted({p for record in runs for p in record.get("partitions_planned", [])}),
            "subplans_removed": median_min_max([float(record.get("subplans_removed", 0)) for record in runs]),
            "timeout_count": sum(bool(record.get("timed_out")) for record in runs),
            "runs": runs,
        }
        _save_checkpoint(checkpoint_dir / "state_checkpoint.json", {
            "state": state, "status": "COMPLETE" if len(summaries) == len(statements) else "INCOMPLETE",
            "warmups": warmups, "measured_runs": measured_runs,
            "queries": summaries, "result_hashes": result_hashes,
        })
    return {"queries": summaries, "result_hashes": result_hashes}


def exact_speedup(baseline: float | None, treatment: float | None) -> float | None:
    """Censored or absent medians cannot support an exact ratio."""
    if baseline is None or treatment is None or treatment <= 0:
        return None
    return baseline / treatment


def _index_size(connection: Any, index_name: str) -> int:
    with connection.cursor() as cursor:
        cursor.execute("SELECT pg_relation_size(%s::regclass)", (f"dw.{index_name}",))
        value = cursor.fetchone()[0]
    return int(value)


def _relation_sizes(connection: Any, qualified_name: str) -> dict[str, int]:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT pg_relation_size(%s::regclass), pg_indexes_size(%s::regclass), "
            "pg_total_relation_size(%s::regclass)",
            (qualified_name, qualified_name, qualified_name),
        )
        relation, indexes, total = cursor.fetchone()
    return {
        "relation_bytes": int(relation),
        "indexes_bytes": int(indexes),
        "total_bytes": int(total),
    }


def _index_constraint_inventory(connection: Any, table: str) -> dict[str, Any]:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname='dw' AND tablename=%s ORDER BY indexname",
            (table,),
        )
        indexes = [{"name": str(name), "definition": str(definition)} for name, definition in cursor.fetchall()]
        cursor.execute(
            "SELECT conname, contype, pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid=%s::regclass ORDER BY conname", (f"dw.{table}",),
        )
        constraints = [{"name": str(name), "type": str(kind), "definition": str(definition)}
                       for name, kind, definition in cursor.fetchall()]
    return {"indexes": indexes, "constraints": constraints}


def _partition_sizes(connection: Any, parent_name: str) -> dict[str, int]:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT coalesce(sum(pg_relation_size(child.oid)), 0), "
            "coalesce(sum(pg_indexes_size(child.oid)), 0), "
            "coalesce(sum(pg_total_relation_size(child.oid)), 0) "
            "FROM pg_inherits inheritance "
            "JOIN pg_class child ON child.oid = inheritance.inhrelid "
            "WHERE inheritance.inhparent = %s::regclass",
            (parent_name,),
        )
        relation, indexes, total = cursor.fetchone()
    return {
        "relation_bytes": int(relation),
        "indexes_bytes": int(indexes),
        "total_bytes": int(total),
    }


def _read_view_definitions(connection: Any) -> dict[str, str]:
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT c.relname, pg_get_viewdef(c.oid, true) "
            "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='analytics' AND c.relkind='v' ORDER BY c.relname"
        )
        rows = cursor.fetchall()
    return {
        str(name): str(definition)
        for name, definition in rows
        if "fct_order_item" in str(definition).lower()
    }


def _recreate_dependent_views(connection: Any, view_sql: dict[str, str]) -> None:
    from psycopg import sql

    with connection.cursor() as cursor:
        for name, definition in view_sql.items():
            cursor.execute(
                sql.SQL("CREATE OR REPLACE VIEW analytics.{} AS {}").format(
                    sql.Identifier(name), sql.SQL(definition)
                )
            )


def _row_total(connection: Any, table: str) -> tuple[int, str]:
    with connection.cursor() as cursor:
        cursor.execute(
            f"SELECT count(*), coalesce(sum(fulfilled_sales_proxy), 0) FROM dw.{table}"
        )
        count, total = cursor.fetchone()
    return int(count), str(total)


def _setup_partitioned_copy(connection: Any) -> dict[str, Any]:
    from psycopg import sql

    before = _row_total(connection, "fct_order_item")
    baseline_inventory = _index_constraint_inventory(connection, "fct_order_item")
    views = _read_view_definitions(connection)
    started = time.perf_counter()
    index_build_seconds = 0.0
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute((PERFORMANCE_DIR / "04_partition_fct_order_item.sql").read_text(encoding="utf-8"))
            cursor.execute(
                "INSERT INTO dw.fct_order_item_m2_v4 SELECT * FROM dw.fct_order_item"
            )
            index_started = time.perf_counter()
            index_columns = {
                "order_date_idx": "order_date_key",
                "product_idx": "product_key",
                "order_idx": "order_id",
            }
            for suffix, column in index_columns.items():
                cursor.execute(
                    sql.SQL("CREATE INDEX {} ON dw.fct_order_item_m2_v4 ({})").format(
                        sql.Identifier(f"m2_v4_fct_item_{suffix}"),
                        sql.Identifier(column),
                    )
                )
            index_build_seconds = time.perf_counter() - index_started
            cursor.execute("ANALYZE dw.fct_order_item_m2_v4")
            cursor.execute("SELECT count(*), count(DISTINCT order_item_id) FROM dw.fct_order_item_m2_v4")
            copy_rows, distinct_ids = cursor.fetchone()
            if copy_rows != distinct_ids:
                raise ValueError("V4 copy has duplicate global order_item_id values")
            copied = _row_total(connection, "fct_order_item_m2_v4")
            if copied != before:
                raise ValueError(f"V4 partition copy changed row count or sales total: {before} -> {copied}")
            cursor.execute(
                "ALTER TABLE dw.fct_order_item RENAME TO fct_order_item_m2_v4_baseline"
            )
            cursor.execute(
                "ALTER TABLE dw.fct_order_item_m2_v4 RENAME TO fct_order_item"
            )
        _recreate_dependent_views(connection, views)
        after = _row_total(connection, "fct_order_item")
        if after != before:
            raise ValueError(f"V4 table swap changed row count or sales total: {before} -> {after}")
    return {
        "build_seconds": time.perf_counter() - started,
        "index_build_seconds": index_build_seconds,
        "before": before,
        "after": after,
        "views_recreated": sorted(views),
        "distinct_order_item_ids": int(distinct_ids),
        "baseline_inventory": baseline_inventory,
        "partitioned_inventory": _index_constraint_inventory(connection, "fct_order_item"),
    }


def _restore_partitioned_copy(connection: Any, view_sql: dict[str, str]) -> None:
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                "ALTER TABLE dw.fct_order_item RENAME TO fct_order_item_m2_v4_partitioned"
            )
            cursor.execute(
                "ALTER TABLE dw.fct_order_item_m2_v4_baseline RENAME TO fct_order_item"
            )
        _recreate_dependent_views(connection, view_sql)
        with connection.cursor() as cursor:
            cursor.execute("DROP TABLE dw.fct_order_item_m2_v4_partitioned CASCADE")


def _run_variant_index(
    connection: Any,
    state: str,
    index_file: str,
    index_name: str,
    statements: dict[str, str],
    warmups: int,
    measured_runs: int,
    plan_root: Path,
    expected_hashes: dict[str, str],
) -> dict[str, Any]:
    started = time.perf_counter()
    with connection.cursor() as cursor:
        cursor.execute((PERFORMANCE_DIR / index_file).read_text(encoding="utf-8"))
        cursor.execute("ANALYZE dw.fct_order_item")
    build_seconds = time.perf_counter() - started
    size = _index_size(connection, index_name)
    try:
        result = _measure_state(
            connection, state, statements, warmups, measured_runs, plan_root, expected_hashes
        )
    finally:
        with connection.cursor() as cursor:
            cursor.execute(f"DROP INDEX IF EXISTS dw.{index_name}")
            cursor.execute("ANALYZE dw.fct_order_item")
    result["index_build_seconds"] = round(build_seconds, 3)
    result["index_size_bytes"] = size
    result["storage"] = _relation_sizes(connection, "dw.fct_order_item")
    return result


def validate_states(states: tuple[str, ...]) -> tuple[str, ...]:
    """Require a same-machine baseline and reject typos rather than skip work."""
    allowed = ("V0", "V1", "V2", "V3", "V4")
    if not states or "V0" not in states or len(set(states)) != len(states) or set(states) - set(allowed):
        raise ValueError("states must be unique V0-V4 names and include V0")
    return tuple(state for state in allowed if state in states)


def run_matrix(
    database: str, source: Path, plan_root: Path,
    selected_states: tuple[str, ...] = ("V0", "V1", "V2", "V3", "V4"),
    supplementary_only: bool = False,
) -> dict[str, Any]:
    """Run V0-V4 on one dedicated database, restoring baseline objects per state."""
    import psycopg

    selected_states = validate_states(selected_states)
    dsn = _database_dsn(database)
    manifest = json.loads((source / "_MANIFEST.json").read_text(encoding="utf-8"))
    statements = {
        path.stem: _query_sql(path)
        for path in sorted(ANALYSIS_DIR.glob("q*.sql"))
    }
    if len(statements) != 10:
        raise ValueError(f"expected 10 analytics queries, found {len(statements)}")
    if supplementary_only:
        if selected_states != ("V0", "V1", "V2", "V3", "V4"):
            raise ValueError("supplementary q10b requires all five states")
        path = PERFORMANCE_DIR / "q10b_v2_window.sql"
        statements = {path.stem: _query_sql(path)}
    with psycopg.connect(dsn, autocommit=True) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SET statement_timeout = '15min'")
            cursor.execute(
                "VACUUM (ANALYZE) dw.dim_date, dw.dim_product, dw.dim_geography, "
                "dw.dim_customer, dw.fct_order_item, dw.fct_shipment, dw.fct_return, "
                "dw.fct_payment, dw.fct_inventory_snapshot, dw.fct_weather_daily"
            )
        probe_plans = {
            query_name: _explain_once(
                connection, query_name, "V0", statement,
                plan_root / "V0" / f"{query_name}_probe.json", "probe",
            )
            for query_name, statement in statements.items()
        }
        projected_seconds = sum(
            float(record.get("execution_time_ms") or 900_000)
            for record in probe_plans.values()
        ) / 1000.0 * len(selected_states) * (5 + 2)
        warmups = 1 if projected_seconds > 6 * 60 * 60 else 2

        v0 = _measure_state(
            connection, "V0", statements, warmups, 5, plan_root, None,
            initial_warmups=probe_plans,
        )
        v0["storage"] = _relation_sizes(connection, "dw.fct_order_item")
        v0["inventory"] = _index_constraint_inventory(connection, "fct_order_item")
        expected_hashes = v0["result_hashes"]
        matrix: dict[str, Any] = {"V0": v0}
        _save_checkpoint(plan_root / "V0" / "state_final.json", v0)
        variant_specs = (
            ("V1", "01_btree.sql", "m2_q06_customer_btree_idx"),
            ("V2", "02_partial.sql", "m2_q07_delivered_partial_idx"),
            ("V3", "03_covering.sql", "m2_q10_sales_covering_idx"),
        )
        for state, filename, index_name in variant_specs:
            if state not in selected_states:
                continue
            matrix[state] = _run_variant_index(
                connection, state, filename, index_name, statements,
                warmups, 5, plan_root, expected_hashes,
            )

            _save_checkpoint(plan_root / state / "state_final.json", matrix[state])

        if "V4" in selected_states:
            view_sql = _read_view_definitions(connection)
            partition_build = _setup_partitioned_copy(connection)
            try:
                matrix["V4"] = _measure_state(
                    connection, "V4", statements, warmups, 5, plan_root, expected_hashes
                )
                matrix["V4"].update(partition_build)
                matrix["V4"]["storage"] = _partition_sizes(connection, "dw.fct_order_item")
                _save_checkpoint(plan_root / "V4" / "state_final.json", matrix["V4"])
            finally:
                _restore_partitioned_copy(connection, view_sql)

    best_by_query: dict[str, Any] = {}
    for query_name in statements:
        medians = {
            state: float(data["queries"][query_name]["execution_time_ms"]["median"])
            for state, data in matrix.items()
            if data["queries"][query_name]["execution_time_ms"] is not None
        }
        best_state = min(medians, key=lambda state: medians[state]) if medians else None
        base = medians.get("V0")
        best_by_query[query_name] = {
            "best_state": best_state,
            "best_median_ms": medians[best_state] if best_state else None,
            "v0_median_ms": base,
            "speedup_vs_v0": exact_speedup(base, medians[best_state] if best_state else None),
            "censored_states": [state for state in matrix if state not in medians],
        }
    return {
        "dataset_manifest_sha256": manifest["manifest_sha256"],
        "total_lines": manifest["total_lines"],
        "database": database,
        "server_settings": inspect_server(database),
        "method": {
            "warm_cache": True,
            "cache_flush": False,
            "warmups_per_state": warmups,
            "measured_runs_per_query_state": 5,
            "statement_timeout_seconds": 900,
            "projected_matrix_seconds": round(projected_seconds, 1),
            "warmup_decision": (
                "DD-M2.2-02 / ADR-0011: one warm-up because projected matrix exceeds six hours"
                if warmups == 1
                else "two warm-ups; projected matrix is within six hours"
            ),
        },
        "supplementary_only": supplementary_only,
        "selected_states": list(selected_states),
        "states": matrix,
        "best_by_query": best_by_query,
    }


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=("preflight", "build-marts", "matrix"), required=True)
    parser.add_argument("--database", default="m2_scale")
    parser.add_argument("--source", type=Path, default=Path(".local/m2/data/large-seed42"))
    parser.add_argument("--output", type=Path, default=Path("codex/runs/M2.2/matrix_results.json"))
    parser.add_argument("--supplementary-only", action="store_true", help="Measure nonempty q10b in all states")
    parser.add_argument("--states", default="V0,V1,V2,V3,V4", help="Comma-separated states; V0 is always required")
    args = parser.parse_args()
    if args.action == "preflight":
        result: dict[str, Any] = {"server_settings": inspect_server(args.database)}
    elif args.action == "build-marts":
        result = build_marts(args.database)
    else:
        result = run_matrix(args.database, args.source, args.output.parent / "plans", tuple(args.states.split(",")), args.supplementary_only)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    print(json.dumps(result, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
