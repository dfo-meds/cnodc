from gcapp.queries import QuerySpecification, IsNull, And, Or, Equals, IsNotNull, In, Between, InEnvelope, Like, BitAnd
from tests.helpers.base_test_case import BaseTestCase


class TestQuerySpecification(BaseTestCase):

    def test_query_spec(self):
        cond = IsNull("foo")
        qs = QuerySpecification(5, 10, ["foobar"], cond)
        self.assertEqual(5, qs.page_index)
        self.assertEqual(10, qs.page_size)
        self.assertEqual(["foobar"], qs.order_by)
        self.assertIs(cond, qs.filters)


class TestSqlConditions(BaseTestCase):

    def test_and(self):
        a = IsNull("foo")
        b = IsNull("bar")
        c = IsNull("baz")
        x = And(a, (b, c))
        and_conditions = [y for y in x.all_conditions()]
        self.assertEqual(3, len(and_conditions))
        self.assertIn(a, and_conditions)
        self.assertIn(b, and_conditions)
        self.assertIn(c, and_conditions)

    def test_or(self):
        a = IsNull("foo")
        b = IsNull("bar")
        c = IsNull("baz")
        x = Or(a, (b, c))
        and_conditions = [y for y in x.all_conditions()]
        self.assertEqual(3, len(and_conditions))
        self.assertIn(a, and_conditions)
        self.assertIn(b, and_conditions)
        self.assertIn(c, and_conditions)

    def test_equals(self):
        a = Equals("foo", "bar", True, False)
        self.assertEqual("foo", a.column_name)
        self.assertEqual("bar", a.value)
        self.assertIs(True, a.or_null)
        self.assertIs(False, a.case_sensitive)

    def test_is_null(self):
        a = IsNull("foo")
        self.assertEqual("foo", a.column_name)

    def test_is_not_null(self):
        a = IsNotNull("foo")
        self.assertEqual("foo", a.column_name)

    def test_in(self):
        a = In("foo", ("bar", "baz"), True)
        self.assertEqual("foo", a.column_name)
        self.assertEqual(("bar", "baz"), a.values)
        self.assertIs(True, a.or_null)

    def test_between(self):
        a = Between("foo", 5, 10, True)
        self.assertEqual("foo", a.column_name)
        self.assertEqual(5, a.lower_bound)
        self.assertEqual(10, a.upper_bound)
        self.assertIs(True, a.or_null)

    def test_in_envelope(self):
        a = InEnvelope("foo", ["5.0 2.0"], 4327, True)
        self.assertEqual("foo", a.column_name)
        self.assertEqual(["5.0 2.0"], a.points)
        self.assertEqual(4327, a.datum)
        self.assertIs(True, a.or_null)

    def test_like(self):
        a = Like("foo", "foo%", True, False)
        self.assertEqual("foo", a.column_name)
        self.assertEqual("foo%", a.pattern)
        self.assertIs(True, a.or_null)
        self.assertIs(False, a.case_sensitive)

    def test_bit_and(self):
        a = BitAnd("foo", 5, True)
        self.assertEqual("foo", a.column_name)
        self.assertEqual(5, a.bit_input)
        self.assertIs(True, a.or_null)
