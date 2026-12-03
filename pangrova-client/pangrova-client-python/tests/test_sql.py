import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import UUID

from pangrova._sql import bind_parameters


class SqlParameterTest(unittest.TestCase):
    def test_values_use_canonical_literals(self):
        rendered = bind_parameters("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?", [
            None, True, -7, 1.25, Decimal("3.10"), "O'Reilly",
            date(2026, 1, 2), datetime(2026, 1, 2, 3, 4, 5),
            UUID("12345678-1234-5678-1234-567812345678"), b"\x00\xff",
        ])
        self.assertEqual(rendered, "SELECT  NULL ,  TRUE ,  -7 ,  1.25 ,  3.10 ,  'O''Reilly' ,  DATE '2026-01-02' ,  TIMESTAMP '2026-01-02 03:04:05' ,  UUID '12345678-1234-5678-1234-567812345678' ,  X'00ff' ")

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
