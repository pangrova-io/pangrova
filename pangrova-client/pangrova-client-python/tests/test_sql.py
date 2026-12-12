import unittest
from datetime import date, datetime, time, timezone
from decimal import Decimal
from uuid import UUID

from pangrova import SqlArray
from pangrova._sql import bind_parameters


class SqlParameterTest(unittest.TestCase):
    def test_values_use_canonical_literals(self):
        rendered = bind_parameters("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?", [
            None, True, -7, 1.25, Decimal("3.10"), "O'Reilly",
            date(2026, 1, 2), datetime(2026, 1, 2, 3, 4, 5),
            UUID("12345678-1234-5678-1234-567812345678"), b"\x00\xff",
        ])
        self.assertEqual(rendered, "SELECT  NULL ,  TRUE ,  -7 ,  1.25 ,  3.10 ,  'O''Reilly' ,  DATE '2026-01-02' ,  TIMESTAMP '2026-01-02 03:04:05.000000' ,  UUID '12345678-1234-5678-1234-567812345678' ,  X'00ff' ")

    def test_temporal_literals_declare_the_microseconds_the_engine_stores(self):
        # isoformat() omits a zero fraction, which would send a different width than the TIME(6)/TIMESTAMP(6)
        # column the value lands in; the digits written are the digits declared.
        self.assertEqual(bind_parameters("SELECT ?, ?", [time(12, 30, 0), datetime(2026, 1, 2, 3, 4, 5)]),
                         "SELECT  TIME '12:30:00.000000' ,  TIMESTAMP '2026-01-02 03:04:05.000000' ")
        self.assertEqual(bind_parameters("SELECT ?", [time(12, 30, 0, 123456)]), "SELECT  TIME '12:30:00.123456' ")

    def test_early_year_timestamps_preserve_iso_width_in_scalar_and_array(self):
        # strftime's year width depends on the platform; canonical SQL needs four year digits.
        for value, expected in [
            (datetime(1, 2, 3, 4, 5, 6), "0001-02-03 04:05:06.000000"),
            (datetime(42, 2, 3, 4, 5, 6, 123456), "0042-02-03 04:05:06.123456"),
            (datetime(999, 2, 3, 4, 5, 6), "0999-02-03 04:05:06.000000"),
            (datetime(9999, 12, 31, 23, 59, 59, 999999), "9999-12-31 23:59:59.999999"),
        ]:
            with self.subTest(value=value):
                self.assertEqual(bind_parameters("SELECT ?", [value]), f"SELECT  TIMESTAMP '{expected}' ")
                self.assertEqual(bind_parameters("SELECT ?", [SqlArray("TIMESTAMP(6)", [value, None])]),
                                 f"SELECT  ARRAY[CAST(TIMESTAMP '{expected}' AS TIMESTAMP(6)),"
                                 "CAST(NULL AS TIMESTAMP(6))] ")

    def test_explicit_typed_arrays_preserve_cells_empty_null_and_snapshot(self):
        labels = ["lake", None, "river "]
        values = SqlArray("VARCHAR", labels)
        labels[0] = "changed"
        nested_source = [[10, None, 20], None, []]
        nested = SqlArray("ARRAY(BIGINT)", nested_source)
        nested_source[0][0] = 99
        self.assertEqual(values.values, ("lake", None, "river "))
        self.assertEqual(nested.values, ((10, None, 20), None, ()))
        self.assertEqual(bind_parameters("SELECT ?, ?, ?, ?", [
            values, SqlArray("BIGINT", [4294967296, None]), SqlArray("VARCHAR", []), nested,
        ]), "SELECT  ARRAY[CAST('lake' AS VARCHAR),CAST(NULL AS VARCHAR),CAST('river ' AS VARCHAR)] , "
             " ARRAY[CAST(4294967296 AS BIGINT),CAST(NULL AS BIGINT)] , "
             " CAST(ARRAY[] AS ARRAY(VARCHAR)) , "
             " ARRAY[ARRAY[CAST(10 AS BIGINT),CAST(NULL AS BIGINT),CAST(20 AS BIGINT)],"
             "CAST(NULL AS ARRAY(BIGINT)),CAST(ARRAY[] AS ARRAY(BIGINT))] ")

    def test_typed_media_decimal_time_uuid_and_float_arrays(self):
        rendered = bind_parameters("SELECT ?, ?, ?, ?, ?, ?", [
            SqlArray("VARBINARY", [b"\x00\x01\xff", None, b"", b"\x0f"]),
            SqlArray("DECIMAL(10,2)", [Decimal("1.25"), None]),
            time(12, 30, 0, 123456), SqlArray("TIME", [time(12, 30, 0, 123456), None]),
            SqlArray("UUID", [UUID("00112233-4455-6677-8899-aabbccddeeff"), None]),
            SqlArray("FLOAT", [1.25, None]),
        ])
        self.assertEqual(rendered, "SELECT  ARRAY[CAST(X'0001ff' AS VARBINARY),CAST(NULL AS VARBINARY),"
                         "CAST(X'' AS VARBINARY),CAST(X'0f' AS VARBINARY)] , "
                         " ARRAY[CAST(1.25 AS DECIMAL(10,2)),CAST(NULL AS DECIMAL(10,2))] , "
                         " TIME '12:30:00.123456' , "
                         " ARRAY[CAST(TIME '12:30:00.123456' AS TIME(6)),CAST(NULL AS TIME(6))] , "
                         " ARRAY[CAST(UUID '00112233-4455-6677-8899-aabbccddeeff' AS UUID),CAST(NULL AS UUID)] , "
                         " ARRAY[CAST(1.25 AS FLOAT),CAST(NULL AS FLOAT)] ")

    def test_element_declarations_follow_the_canonical_type_grammar(self):
        # A declaration is admitted in the vocabulary the engine authors, so the type the client renders and the
        # type the column carries cannot drift apart; vendor spellings are refused rather than guessed.
        for retired in ["INT", "STRING", "DOUBLE PRECISION", "NUMERIC", "NUMERIC(10,2)", "CHAR", "BINARY"]:
            with self.subTest(element_type=retired), self.assertRaises(TypeError):
                SqlArray(retired, [])
        with self.assertRaises(ValueError):
            SqlArray("DECIMAL", [Decimal("1")])
        self.assertEqual(SqlArray("REAL", [1.5]).element_type, "FLOAT")
        self.assertEqual(SqlArray("TIMESTAMP", [datetime(2026, 1, 2, 3, 4, 5)]).element_type, "TIMESTAMP(6)")
        self.assertEqual(SqlArray("TIME(3)", [time(1, 2, 3, 100000)]).element_type, "TIME(3)")
        self.assertEqual(SqlArray("VARCHAR(20)", ["a"]).element_type, "VARCHAR(20)")
        self.assertEqual(SqlArray("ARRAY(DECIMAL(4,2))", [[Decimal("1.25")]]).element_type,
                         "ARRAY(DECIMAL(4,2))")

    def test_element_values_finer_than_the_declared_scale_are_refused(self):
        with self.assertRaisesRegex(ValueError, "finer than the declared element type"):
            SqlArray("TIME(3)", [time(1, 2, 3, 123456)])
        with self.assertRaisesRegex(ValueError, "finer than the declared element type"):
            SqlArray("TIMESTAMP(0)", [datetime(2026, 1, 2, 3, 4, 5, 1)])
        self.assertEqual(bind_parameters("SELECT ?", [SqlArray("CHAR(3)", ["ab"])]),
                         "SELECT  ARRAY[CAST('ab' AS CHAR(3))] ")
        self.assertEqual(bind_parameters("SELECT ?", [SqlArray("BINARY(2)", [b"\x00"])]),
                         "SELECT  ARRAY[CAST(X'00' AS BINARY(2))] ")

    def test_exact_decimal_and_wide_integer_use_server_decimal_grammar(self):
        values = [
            (Decimal("42"), "42E+0"),
            (Decimal("9223372036854775808"), "9223372036854775808E+0"),
            (Decimal("-99999999999999999999999999999999999999"),
             "-99999999999999999999999999999999999999E+0"),
            (1 << 63, "9223372036854775808E+0"),
            (-(1 << 63) - 1, "-9223372036854775809E+0"),
            ((10 ** 38) - 1, "99999999999999999999999999999999999999E+0"),
            (-(1 << 63), "-9223372036854775808"),
            ((1 << 63) - 1, "9223372036854775807"),
            (Decimal("1E+37"), "1E+37"),
            (Decimal("1E-38"), "1E-38"),
            (Decimal("-1E-38"), "-1E-38"),
            (Decimal("0E-38"), "0E-38"),
            (Decimal("0E+39"), "0E+0"),
            (Decimal("3.10"), "3.10"),
        ]
        for value, expected in values:
            with self.subTest(value=value):
                self.assertEqual(bind_parameters("SELECT ?", [value]), "SELECT  " + expected + " ")

    def test_exact_numeric_parameters_refuse_unrepresentable_precision_or_scale(self):
        for value in [Decimal("1E+38"), Decimal("1E-39"), Decimal("0E-39"),
                      Decimal("999999999999999999999999999999999999999"),
                      10 ** 38, -(10 ** 38)]:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "DECIMAL"):
                bind_parameters("SELECT ?", [value])

    def test_quoted_markers_and_comments_are_not_parameters(self):
        sql = "SELECT '?', \"a?\"\"b\", `a?``b`, /* ? */ ? -- ?\n, ?"
        self.assertEqual(bind_parameters(sql, [1, 2]),
                         "SELECT '?', \"a?\"\"b\", `a?``b`, /* ? */  1  -- ?\n,  2 ")

    def test_missing_excess_and_malformed_templates_fail(self):
        for sql, values in [("SELECT ?", []), ("SELECT 1", [1]),
                            ("SELECT 'unfinished ?", [1]), ("SELECT /* comment ?", [1])]:
            with self.subTest(sql=sql), self.assertRaises(ValueError):
                bind_parameters(sql, values)

    def test_unsupported_values_do_not_call_user_conversions(self):
        class Custom:
            def __str__(self):
                raise AssertionError("client must not call this conversion")
        for value in [Custom(), {}, [], datetime(2026, 1, 2, tzinfo=timezone.utc)]:
            with self.subTest(value_type=type(value)), self.assertRaises(TypeError):
                bind_parameters("SELECT ?", [value])

    def test_invalid_numbers_and_null_text_fail(self):
        for value in [float("nan"), float("inf"), Decimal("NaN"), "a\x00b"]:
            with self.assertRaises(ValueError):
                bind_parameters("SELECT ?", [value])
