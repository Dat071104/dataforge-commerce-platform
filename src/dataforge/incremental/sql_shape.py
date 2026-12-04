"""BigQuery SQL AST and statement-shape checks for M3/M4 incremental templates.

Parser acceptance alone is insufficient for GoogleSQL: pinned sqlglot accepts
``SELECT ... WHERE ...`` without a ``FROM`` clause, which BigQuery rejects at
execution time. This module enforces GoogleSQL clause invariants alongside
transaction, fencing, parameter, and destination-shape assertions.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import sqlglot
from sqlglot import Token, TokenType, exp
from sqlglot.errors import ErrorLevel, SqlglotError


class SqlShapeError(ValueError):
    """Raised when an emitted SQL statement or script fails GoogleSQL shape checks."""


@dataclass(frozen=True)
class ParsedStatement:
    """One parsed SQL statement from a BigQuery script."""

    kind: str
    sql: str
    ast: exp.Expr
    assert_message: str | None = None


def _table_fqn(table: exp.Table) -> str:
    return ".".join(part for part in (table.catalog, table.db, table.name) if part)


def _insert_target(insert: exp.Insert) -> tuple[str, tuple[str, ...]]:
    target = insert.this
    if isinstance(target, exp.Schema):
        inner = target.this
        if not isinstance(inner, exp.Table):
            raise SqlShapeError("INSERT target schema must wrap a table")
        cols = tuple(expr.name for expr in target.expressions)
        return _table_fqn(inner), cols
    if isinstance(target, exp.Table):
        return _table_fqn(target), ()
    raise SqlShapeError("INSERT target must be a table or schema-qualified table")


def split_sql_statements(sql_text: str) -> tuple[str, ...]:
    """Split a BigQuery SQL script on top-level semicolons using the BigQuery lexer."""
    if not isinstance(sql_text, str) or not sql_text.strip():
        raise SqlShapeError("SQL text must be a non-empty string")
    dialect = sqlglot.Dialect.get_or_raise("bigquery")
    try:
        tokens = dialect.tokenize(sql_text)
    except SqlglotError as exc:
        raise SqlShapeError(f"failed to tokenize BigQuery SQL: {exc}") from exc

    statements: list[str] = []
    start = 0
    for token in tokens:
        if token.token_type == TokenType.SEMICOLON:
            chunk = sql_text[start : token.start].strip()
            if chunk:
                statements.append(chunk)
            start = token.end + 1
    tail = sql_text[start:].strip()
    if tail:
        statements.append(tail)
    if not statements:
        raise SqlShapeError("SQL script contains no statements")
    return tuple(statements)


def validate_select_shapes(node: exp.Expr) -> None:
    """Enforce GoogleSQL SELECT invariants that sqlglot's parser does not reject."""
    for child in node.walk():
        if isinstance(child, exp.Command):
            raise SqlShapeError(f"unrecognized SQL command node: {child.sql(dialect='bigquery')}")
        if not isinstance(child, exp.Select):
            continue
        has_from = child.args.get("from_") is not None
        if child.args.get("where") is not None and not has_from:
            raise SqlShapeError("GoogleSQL SELECT with WHERE requires an outer FROM clause")
        if (
            child.args.get("group") is not None
            or child.args.get("having") is not None
            or child.args.get("qualify") is not None
        ) and not has_from:
            raise SqlShapeError(
                "GoogleSQL SELECT with GROUP BY/HAVING/QUALIFY requires a FROM clause"
            )


def _split_assert_statement(tokens: list[Token], stmt: str) -> tuple[str, str | None]:
    """Extract predicate and optional AS 'message' from a BigQuery ASSERT statement."""
    if len(tokens) < 2 or tokens[0].text.upper() != "ASSERT":
        raise SqlShapeError("expected ASSERT statement")
    predicate_end = len(stmt)
    message: str | None = None
    # BigQuery ASSERT syntax: ASSERT <boolean_expr> [AS <string_literal>]
    if len(tokens) >= 4 and tokens[-1].token_type == TokenType.STRING:
        penultimate = tokens[-2]
        if penultimate.token_type == TokenType.ALIAS or penultimate.text.upper() == "AS":
            predicate_end = penultimate.start
            message = tokens[-1].text
    predicate = stmt[tokens[0].end + 1 : predicate_end].strip()
    if not predicate:
        raise SqlShapeError("ASSERT statement is missing its boolean predicate")
    return predicate, message


def parse_bigquery_statement(stmt: str) -> ParsedStatement:
    """Parse one BigQuery script statement and validate all nested SELECT shapes."""
    dialect = sqlglot.Dialect.get_or_raise("bigquery")
    try:
        tokens = dialect.tokenize(stmt)
    except SqlglotError as exc:
        raise SqlShapeError(f"invalid BigQuery tokens: {exc}") from exc
    if not tokens:
        raise SqlShapeError("empty SQL statement")

    if tokens[0].text.upper() == "ASSERT":
        predicate, message = _split_assert_statement(tokens, stmt)
        try:
            ast = sqlglot.parse_one(
                f"SELECT ({predicate}) AS _assert_predicate",
                read="bigquery",
                error_level=ErrorLevel.RAISE,
            )
        except SqlglotError as exc:
            raise SqlShapeError(f"invalid ASSERT predicate: {exc}") from exc
        validate_select_shapes(ast)
        return ParsedStatement(kind="ASSERT", sql=stmt, ast=ast, assert_message=message)

    try:
        parsed = sqlglot.parse(stmt, read="bigquery", error_level=ErrorLevel.RAISE)
    except SqlglotError as exc:
        raise SqlShapeError(f"invalid BigQuery SQL: {exc}") from exc
    if len(parsed) != 1 or parsed[0] is None:
        raise SqlShapeError("statement must parse to a single SQL AST node")
    ast = parsed[0]
    validate_select_shapes(ast)
    return ParsedStatement(kind=type(ast).__name__.upper(), sql=stmt, ast=ast)


def validate_bigquery_script(sql_text: str) -> tuple[ParsedStatement, ...]:
    """Parse every statement in a BigQuery script and verify transaction balance."""
    statements = tuple(parse_bigquery_statement(stmt) for stmt in split_sql_statements(sql_text))
    in_tx = False
    for parsed in statements:
        if isinstance(parsed.ast, exp.Transaction):
            if in_tx:
                raise SqlShapeError("nested BEGIN TRANSACTION is not allowed")
            in_tx = True
        elif isinstance(parsed.ast, exp.Commit):
            if not in_tx:
                raise SqlShapeError("COMMIT TRANSACTION without matching BEGIN TRANSACTION")
            in_tx = False
    if in_tx:
        raise SqlShapeError("unclosed BEGIN TRANSACTION without COMMIT TRANSACTION")
    return statements


def _referenced_tables(node: exp.Expr) -> set[str]:
    return {_table_fqn(table) for table in node.find_all(exp.Table)}


def _assert_singleton_unnest_one(query: exp.Select) -> None:
    if query.args.get("joins"):
        raise SqlShapeError("NO_OP checkpoint SELECT may not contain extra JOIN sources")
    from_clause = query.args.get("from_")
    if not isinstance(from_clause, exp.From):
        raise SqlShapeError("NO_OP checkpoint SELECT requires an outer FROM clause")
    source = from_clause.this
    if not isinstance(source, exp.Unnest) or len(source.expressions) != 1:
        raise SqlShapeError("NO_OP checkpoint SELECT FROM must use singleton UNNEST([1])")
    arr = source.expressions[0]
    if not isinstance(arr, exp.Array) or len(arr.expressions) != 1:
        raise SqlShapeError("NO_OP checkpoint SELECT UNNEST array must contain exactly 1 element")
    elem = arr.expressions[0]
    if not isinstance(elem, exp.Literal) or elem.is_string or str(elem.this) != "1":
        raise SqlShapeError("NO_OP checkpoint SELECT UNNEST array must equal literal [1]")


def validate_backfill_noop_script(
    sql_text: str,
    *,
    checkpoint_table: str,
    lock_table: str,
    target_table: str,
) -> tuple[ParsedStatement, ...]:
    """Validate M4 backfill NO_OP checkpoint transaction via strict 5-statement allowlist."""
    statements = validate_bigquery_script(sql_text)
    if len(statements) != 5:
        raise SqlShapeError(
            f"NO_OP completion script must contain exactly 5 statements, got {len(statements)}"
        )
    s_begin, s_fence, s_insert, s_update, s_commit = statements
    if not isinstance(s_begin.ast, exp.Transaction):
        raise SqlShapeError("NO_OP completion must start with BEGIN TRANSACTION")
    if s_fence.kind != "ASSERT" or lock_table not in _referenced_tables(s_fence.ast):
        raise SqlShapeError("NO_OP completion statement 2 must be lock-fence ASSERT")
    if not isinstance(s_insert.ast, exp.Insert):
        raise SqlShapeError("NO_OP completion statement 3 must be checkpoint INSERT")
    dest, cols = _insert_target(s_insert.ast)
    if dest == target_table:
        raise SqlShapeError("NO_OP completion must not insert into target table")
    if dest != checkpoint_table:
        raise SqlShapeError(f"unexpected NO_OP INSERT destination: {dest}")
    if cols:
        raise SqlShapeError("NO_OP checkpoint INSERT must match the 5-column table layout")
    query = s_insert.ast.expression
    if not isinstance(query, exp.Select):
        raise SqlShapeError("NO_OP checkpoint INSERT source must be a SELECT")
    if len(query.expressions) != 5:
        raise SqlShapeError(
            f"NO_OP checkpoint INSERT must project 5 columns, got {len(query.expressions)}"
        )
    last_proj = query.expressions[-1]
    if not isinstance(last_proj, exp.Literal) or not last_proj.is_string or last_proj.this != "NO_OP":
        raise SqlShapeError("NO_OP checkpoint INSERT must emit literal 'NO_OP' job_id")
    _assert_singleton_unnest_one(query)
    where = query.args.get("where")
    if where is None or not any(
        isinstance(n, exp.Not) and isinstance(n.this, exp.Exists) for n in where.walk()
    ):
        raise SqlShapeError("NO_OP checkpoint SELECT must guard idempotency with WHERE NOT EXISTS")
    if not isinstance(s_update.ast, exp.Update):
        raise SqlShapeError("NO_OP completion statement 4 must be lock UPDATE")
    if not isinstance(s_update.ast.this, exp.Table) or _table_fqn(s_update.ast.this) != lock_table:
        raise SqlShapeError("NO_OP completion UPDATE may target only the lock table")
    if not isinstance(s_commit.ast, exp.Commit):
        raise SqlShapeError("NO_OP completion must end with COMMIT TRANSACTION")
    return statements


def validate_backfill_publish_script(
    sql_text: str,
    *,
    target_table: str,
    stage_table: str,
    checkpoint_table: str,
    lock_table: str,
    expected_columns: tuple[str, ...],
) -> tuple[ParsedStatement, ...]:
    """Validate M4 backfill partition publication via strict per-position statement allowlist."""
    statements = validate_bigquery_script(sql_text)
    if len(statements) != 13:
        raise SqlShapeError(
            f"publication script must contain exactly 13 allowlisted statements, got {len(statements)}"
        )
    if not isinstance(statements[0].ast, exp.Transaction):
        raise SqlShapeError("publication script must start with BEGIN TRANSACTION")
    if not isinstance(statements[-1].ast, exp.Commit):
        raise SqlShapeError("publication script must end with COMMIT TRANSACTION")

    required_pre = (
        "lost writer",
        "source count changed",
        "duplicate candidate",
        "frozen typed partition mismatch",
    )
    for offset, expected_msg in enumerate(required_pre, start=1):
        stmt = statements[offset]
        if stmt.kind != "ASSERT" or stmt.assert_message != expected_msg:
            raise SqlShapeError(
                f"pre-DELETE assertions out of order or unallowlisted at position {offset}: "
                f"expected ASSERT '{expected_msg}', got {stmt.kind} ({stmt.assert_message})"
            )

    frozen_stmt = statements[4]
    if "@frozen_rows_json" not in frozen_stmt.sql:
        raise SqlShapeError("frozen typed assertion must bind @frozen_rows_json parameter")
    frozen_selects = [s for s in frozen_stmt.ast.find_all(exp.Select)]
    if not any(
        tuple(col.name for col in sel.expressions if isinstance(col, exp.Column)) == expected_columns
        for sel in frozen_selects
    ):
        raise SqlShapeError("frozen typed assertion must project all expected columns")

    delete_stmt = statements[5]
    if (
        not isinstance(delete_stmt.ast, exp.Delete)
        or not isinstance(delete_stmt.ast.this, exp.Table)
        or _table_fqn(delete_stmt.ast.this) != target_table
    ):
        raise SqlShapeError("statement 6 must be DELETE FROM approved target table")
    if delete_stmt.ast.args.get("where") is None:
        raise SqlShapeError("target DELETE must include a partition WHERE predicate")

    target_insert_stmt = statements[6]
    if not isinstance(target_insert_stmt.ast, exp.Insert):
        raise SqlShapeError("statement 7 must be INSERT INTO approved target table")
    insert_dest, target_cols = _insert_target(target_insert_stmt.ast)
    if insert_dest != target_table:
        raise SqlShapeError(f"target INSERT destination mismatch: {insert_dest}")
    if target_cols != expected_columns:
        raise SqlShapeError(f"target INSERT columns {target_cols} != expected {expected_columns}")
    insert_query = target_insert_stmt.ast.expression
    if not isinstance(insert_query, exp.Select) or stage_table not in _referenced_tables(insert_query):
        raise SqlShapeError("target INSERT must SELECT from approved stage table")
    if insert_query.args.get("where") is None:
        raise SqlShapeError("target INSERT SELECT must filter by business_date")

    required_post = (
        "global target duplicate key",
        "published mismatch",
        "published loss",
    )
    for offset, expected_msg in enumerate(required_post, start=7):
        stmt = statements[offset]
        if stmt.kind != "ASSERT" or stmt.assert_message != expected_msg:
            raise SqlShapeError(
                f"post-INSERT assertions mismatch at position {offset}: "
                f"expected ASSERT '{expected_msg}', got {stmt.kind} ({stmt.assert_message})"
            )

    cp_insert_stmt = statements[10]
    if not isinstance(cp_insert_stmt.ast, exp.Insert) or _insert_target(cp_insert_stmt.ast)[0] != checkpoint_table:
        raise SqlShapeError("statement 11 must insert exactly one checkpoint row")
    cp_values = cp_insert_stmt.ast.expression
    if not isinstance(cp_values, exp.Values) or len(cp_values.expressions) != 1:
        raise SqlShapeError("checkpoint INSERT must provide one VALUES tuple")
    if len(cp_values.expressions[0].expressions) != 5:
        raise SqlShapeError("checkpoint INSERT VALUES must have 5 fields")

    lock_update_stmt = statements[11]
    if (
        not isinstance(lock_update_stmt.ast, exp.Update)
        or not isinstance(lock_update_stmt.ast.this, exp.Table)
        or _table_fqn(lock_update_stmt.ast.this) != lock_table
    ):
        raise SqlShapeError("statement 12 must update only the lock table before COMMIT")
    return statements


def validate_updated_at_merge_script(
    sql_text: str, *, current_table: str, stage_table: str
) -> tuple[ParsedStatement, ...]:
    """Validate M4 updated_at transactional MERGE script AST and pre-merge assertions."""
    statements = validate_bigquery_script(sql_text)
    if len(statements) != 5:
        raise SqlShapeError(f"expected 5 statements in updated_at merge script, got {len(statements)}")
    if not isinstance(statements[0].ast, exp.Transaction) or not isinstance(
        statements[-1].ast, exp.Commit
    ):
        raise SqlShapeError("updated_at merge script must be wrapped in BEGIN/COMMIT TRANSACTION")
    if [s.kind for s in statements[1:4]] != ["ASSERT", "ASSERT", "MERGE"]:
        raise SqlShapeError("updated_at merge must execute two ASSERTs before MERGE")
    merge_ast = statements[3].ast
    assert isinstance(merge_ast, exp.Merge)
    if not isinstance(merge_ast.this, exp.Table) or _table_fqn(merge_ast.this) != current_table:
        raise SqlShapeError("MERGE target must match current table")
    if stage_table not in _referenced_tables(merge_ast):
        raise SqlShapeError("MERGE must source from approved stage table")
    return statements


def validate_updated_at_checkpoint_sql(
    sql_text: str, *, checkpoint_table: str
) -> tuple[ParsedStatement, ...]:
    """Validate M4 updated_at checkpoint MERGE SQL shape."""
    statements = validate_bigquery_script(sql_text)
    if len(statements) != 1 or not isinstance(statements[0].ast, exp.Merge):
        raise SqlShapeError("checkpoint SQL must be a single MERGE statement")
    merge_ast = statements[0].ast
    if not isinstance(merge_ast.this, exp.Table) or _table_fqn(merge_ast.this) != checkpoint_table:
        raise SqlShapeError("checkpoint MERGE destination mismatch")
    return statements


def validate_emitted_sql_shape(sql_text: str) -> tuple[ParsedStatement, ...]:
    """Validate any emitted BigQuery SQL statement or script against GoogleSQL AST shape rules."""
    return validate_bigquery_script(sql_text)


def assert_frozen_json_parameter(
    query_parameters: list[Any] | None, *, expected_rows: int
) -> list[dict[str, Any]]:
    """Verify @frozen_rows_json ScalarQueryParameter type, schema keys, and row count."""
    if not query_parameters or len(query_parameters) != 1:
        raise SqlShapeError("expected exactly one @frozen_rows_json query parameter")
    param = query_parameters[0]
    if getattr(param, "name", None) != "frozen_rows_json" or getattr(param, "type_", None) != "STRING":
        raise SqlShapeError("parameter must be STRING @frozen_rows_json")
    payload = json_loads_list(getattr(param, "value", None))
    if len(payload) != expected_rows:
        raise SqlShapeError(f"@frozen_rows_json row count {len(payload)} != expected {expected_rows}")
    expected_keys = {"pk", "updated_at", "business_date", "amount", "status", "is_deleted"}
    for row in payload:
        if not isinstance(row, dict) or set(row.keys()) != expected_keys:
            raise SqlShapeError("@frozen_rows_json row keys do not match 6-column contract")
    return payload


def json_loads_list(raw: Any) -> list[dict[str, Any]]:
    import json

    if not isinstance(raw, str):
        raise SqlShapeError("@frozen_rows_json value must be a JSON string")
    parsed = json.loads(raw)
    if not isinstance(parsed, list):
        raise SqlShapeError("@frozen_rows_json must decode to a JSON array")
    return parsed
