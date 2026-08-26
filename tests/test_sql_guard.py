"""Security tests for api.deps.assert_read_only_sql (the Trino passthrough guard).

This pure function is the injection boundary for GET /v1/iceberg/query;
these tests pin its behaviour against evasion attempts.
"""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from api.deps import assert_read_only_sql, strip_sql_comments


def accepts(sql: str) -> str:
    return assert_read_only_sql(sql)


def rejects(sql: str) -> HTTPException:
    with pytest.raises(HTTPException) as exc_info:
        assert_read_only_sql(sql)
    return exc_info.value


class TestAcceptedStatements:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT 1",
            "select * from iceberg.silver.enriched_events",
            "  SELECT 1  ",
            "WITH t AS (SELECT 1) SELECT * FROM t",
            "SHOW TABLES",
            "SHOW SCHEMAS FROM iceberg",
            "DESCRIBE iceberg.silver.enriched_events",
            "SELECT 'it''s fine' FROM t",
        ],
    )
    def test_read_only_statements_pass(self, sql):
        assert accepts(sql)

    def test_comments_are_stripped_and_statement_returned_clean(self):
        out = accepts("SELECT 1 -- trailing note")
        assert out == "SELECT 1"

    def test_block_comments_do_not_hide_the_first_keyword(self):
        # The first keyword check runs on the comment-stripped statement.
        out = accepts("/* hi */ SELECT 1")
        assert out.upper().startswith("SELECT")


class TestRejectedStatements:
    def test_write_keywords_rejected(self):
        for sql in (
            "DROP TABLE iceberg.silver.enriched_events",
            "DELETE FROM iceberg.silver.enriched_events",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET x = 1",
            "CREATE TABLE t (x int)",
            "ALTER TABLE t ADD COLUMN y int",
            "CALL system.expire_snapshots('t')",
            "GRANT SELECT ON t TO PUBLIC",
        ):
            rejects(sql)

    def test_stacked_statements_rejected_even_when_both_readonly(self):
        rejects("SELECT 1; SELECT 2")

    def test_write_smuggled_after_select_rejected(self):
        rejects("SELECT 1; DROP TABLE x")

    def test_comment_obfuscation_cannot_smuggle_a_write(self):
        # Writes hidden behind leading comments are exposed by stripping and
        # then rejected on the real first keyword.
        rejects("-- nothing to see\nDROP TABLE x")
        rejects("/* */ DELETE FROM t")
        rejects("-- a\n-- b\nINSERT INTO t VALUES (1)")

    def test_explain_is_rejected_because_analyze_executes(self):
        # EXPLAIN ANALYZE <write> executes the inner statement in Trino, so
        # the whole EXPLAIN family is disallowed on this endpoint.
        exc = rejects("EXPLAIN ANALYZE INSERT INTO t VALUES (1)")
        assert exc.status_code == 403
        rejects("EXPLAIN SELECT 1")

    def test_empty_input_rejected(self):
        exc = rejects("   ")
        assert exc.status_code == 403

    def test_lone_semicolon_rejected(self):
        rejects(";")

    def test_rejections_are_403(self):
        for sql in ("", ";", "DROP TABLE x"):
            with pytest.raises(HTTPException) as exc_info:
                assert_read_only_sql(sql)
            assert exc_info.value.status_code == 403

    def test_trailing_semicolon_is_a_single_statement(self):
        # A trailing ';' does not create a second (empty) statement.
        assert accepts("SELECT 1;").upper().startswith("SELECT")


class TestStripComments:
    def test_line_and_block_comments_removed(self):
        out = strip_sql_comments("-- a\nSELECT 1")
        assert out == "SELECT 1"
        out2 = strip_sql_comments("SELECT /* c */ 1")
        assert out2.startswith("SELECT") and "/*" not in out2 and "*/" not in out2
        assert "1" in out2
