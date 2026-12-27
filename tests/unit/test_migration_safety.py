"""Regression tests for migration ordering, constraints and warnings."""
from schemaforge.comparator import Comparator
from schemaforge.main import get_generator, get_parser


def migrate(dialect, old, new):
    parser = get_parser(dialect)
    plan = Comparator().compare(parser.parse(old), parser.parse(new))
    return get_generator(dialect).generate_migration(plan)


def test_view_is_created_after_the_column_it_uses():
    for dialect in ("postgres", "snowflake"):
        sql = migrate(
            dialect,
            "CREATE TABLE t (id INT); CREATE VIEW v AS SELECT id FROM t;",
            "CREATE TABLE t (id INT, made INT); CREATE VIEW v AS SELECT id, made FROM t;",
        ).upper()
        assert sql.index("ADD COLUMN") < sql.index("CREATE VIEW")


def test_inline_foreign_key_cascade_is_detected():
    base = "CREATE TABLE c (id INT PRIMARY KEY); CREATE TABLE o (cid INT REFERENCES c(id){});"
    sql = migrate("postgres", base.format(""), base.format(" ON DELETE CASCADE"))
    assert 'DROP CONSTRAINT "o_cid_fkey"' in sql
    assert 'REFERENCES "c"("id") ON DELETE CASCADE' in sql


def test_new_check_is_in_the_sql():
    sql = migrate("postgres", "CREATE TABLE t (age INT);", "CREATE TABLE t (age INT CHECK (age >= 0));")
    assert "CHECK (age >= 0)" in sql


def test_possible_rename_is_flagged():
    sql = migrate("postgres", "CREATE TABLE t (name TEXT);", "CREATE TABLE t (full_name TEXT);")
    assert "may be a rename" in sql


def test_default_is_set_before_not_null():
    sql = migrate("postgres", "CREATE TABLE t (a INT);", "CREATE TABLE t (a INT NOT NULL DEFAULT 0);")
    assert sql.index("SET DEFAULT") < sql.index("SET NOT NULL")


def test_snowflake_folds_unquoted_names_and_keeps_quoted_ones():
    unquoted = migrate("snowflake", "CREATE TABLE customers (id INT);", "CREATE TABLE customers (id INT, age INT);")
    assert 'ALTER TABLE "CUSTOMERS" ADD COLUMN "AGE"' in unquoted
    quoted = migrate("snowflake", 'CREATE TABLE "customers" (id INT);', 'CREATE TABLE "customers" (id INT, age INT);')
    assert 'ALTER TABLE "customers"' in quoted


def test_new_trigger_is_emitted_and_dropped_with_its_table():
    table = "CREATE TABLE t (id INT);"
    trigger = " CREATE TRIGGER tg BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f();"
    assert "CREATE TRIGGER tg" in migrate("postgres", table, table + trigger)
    assert "DROP TRIGGER tg ON t;" in migrate("postgres", table + trigger, table)
