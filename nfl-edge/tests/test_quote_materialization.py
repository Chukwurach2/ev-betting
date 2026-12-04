"""Offline retry regressions for the real collector function; no database or API."""
import ast
import copy
import hashlib
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = ROOT / "ops" / "collect_checkpoints.py"


def load_materializer():
    tree = ast.parse(SOURCE.read_text())
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                    and n.name == "materialize_quotes")
    scope = {
        "hashlib": hashlib,
        "checkpoints_table": lambda sport: sport + "_edge_checkpoints",
        "odds_quotes_table": lambda sport: sport + "_edge_odds_quotes",
    }
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(SOURCE), "exec"), scope)
    return scope["materialize_quotes"]


def quote(selection):
    return dict(provider_event_id="event", market="FULL_GAME_TOTAL",
                selection=selection, line=44.5, sportsbook_key="book",
                observed_at="2026-12-01T00:00:00Z")


class Connection:
    """Models autocommit persistence and the old checkpoint-level SQL filter."""
    def __init__(self, quotes, fail_insert=None):
        self.row = dict(checkpoint_key="cp", game_id="game",
                        kickoff="2026-12-01T01:00:00Z",
                        quotes=quotes, home_team="home", away_team="away")
        self.saved = {}
        self.inserts = 0
        self.fail_insert = fail_insert
        self.tables = []

    def execute(self, sql, args=None):
        if "SELECT c.checkpoint_key" in sql:
            self.tables.append(sql)
            # Actual old predicate discards a checkpoint after even one commit.
            self.selected = [] if "AND NOT EXISTS" in sql and self.saved else [
                dict(copy.deepcopy(self.row), materialized_quote_ids=list(self.saved))
            ]
            return self
        self.assert_insert(sql)
        self.inserts += 1
        if self.inserts == self.fail_insert:
            raise RuntimeError("injected interruption")
        self.saved.setdefault(args[0], args)
        return self

    def assert_insert(self, sql):
        if "INSERT INTO public." not in sql or "ON CONFLICT (quote_id) DO NOTHING" not in sql:
            raise AssertionError(sql)
        self.tables.append(sql)

    def fetchall(self):
        return self.selected


class Materialization(unittest.TestCase):
    def setUp(self):
        self.materialize = load_materializer()

    def test_retry_recovers_after_one_autocommitted_insert(self):
        db = Connection([quote("Over"), quote("Under")], fail_insert=2)
        with self.assertRaisesRegex(RuntimeError, "interruption"):
            self.materialize(db)
        self.assertEqual(len(db.saved), 1)
        report = self.materialize(db)
        self.assertEqual(len(db.saved), 2)
        self.assertEqual(report, dict(checkpoints_materialized=1, quote_rows_attempted=1))

    def test_complete_checkpoint_has_no_repeat_insert_attempts(self):
        db = Connection([quote("Over"), quote("Under")])
        self.assertEqual(self.materialize(db)["quote_rows_attempted"], 2)
        self.assertEqual(self.materialize(db),
                         dict(checkpoints_materialized=0, quote_rows_attempted=0))
        self.assertEqual(db.inserts, 2)

    def test_existing_unrelated_id_is_not_completeness_proof(self):
        db = Connection([quote("Over")])
        db.saved["unrelated-id"] = ("unrelated-id",)
        self.assertEqual(self.materialize(db)["quote_rows_attempted"], 1)
        self.assertEqual(len(db.saved), 2)

    def test_duplicate_payload_identity_attempted_once(self):
        db = Connection([quote("Over"), quote("Over")])
        self.assertEqual(self.materialize(db)["quote_rows_attempted"], 1)
        self.assertEqual(len(db.saved), 1)

    def test_empty_payload_is_not_materialized(self):
        self.assertEqual(self.materialize(Connection([])),
                         dict(checkpoints_materialized=0, quote_rows_attempted=0))

    def test_failure_before_first_insert_can_retry(self):
        db = Connection([quote("Over")], fail_insert=1)
        with self.assertRaises(RuntimeError):
            self.materialize(db)
        self.assertFalse(db.saved)
        self.assertEqual(self.materialize(db)["quote_rows_attempted"], 1)

    def test_college_target_is_separate(self):
        db = Connection([quote("Over")])
        self.materialize(db, sport="ncaaf")
        self.assertTrue(any("public.ncaaf_edge_checkpoints" in sql for sql in db.tables))
        self.assertTrue(any("INSERT INTO public.ncaaf_edge_odds_quotes" in sql for sql in db.tables))
        self.assertFalse(any("public.nfl_edge_" in sql for sql in db.tables))


if __name__ == "__main__":
    unittest.main()

