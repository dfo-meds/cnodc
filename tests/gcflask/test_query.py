import typing as t

from gcapp.queries import QuerySpecification, SqlCondition, Equals, And
from gcflask.datatables import DataQuery
from tests.helpers.base_test_case import BaseTestCase


class DummyQueryManager:

    def __init__(self, data: list[dict[str, t.Any]]):
        self._data = data

    def __enter__(self) -> t.Self:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        ...

    def stream_results(self,
                       filters: SqlCondition | None = None,
                       order_by: str | tuple[str, bool] | None = None,
                       offset: int | None = None,
                       limit: int | None = None,
                       columns: list[str] | None = None) -> t.Generator[dict]:
        yield from self._data

    def count_results(self, filters: SqlCondition | None = None) -> int:
        return len(self._data)



class TestDataQuery(BaseTestCase):

    def test_no_base(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]))
        filters = dq._base_kwargs()
        self.assertIn("filters", filters)
        self.assertIsNone(filters.get("filters"))

    def test_base_filter(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]), Equals("num", 1))
        filters = dq._base_kwargs()
        self.assertIn("filters", filters)
        self.assertIsInstance(filters.get("filters"), Equals)

    def test_qs_filters(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]))
        filters = dq._filtered_kwargs(QuerySpecification(filters=Equals("num", 1)))
        self.assertIn("filters", filters)
        self.assertIsInstance(filters.get("filters"), Equals)

    def test_qs_and_base_filter(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]), filters=Equals("num", 2))
        filters = dq._filtered_kwargs(QuerySpecification(filters=Equals("num", 1)))
        self.assertIn("filters", filters)
        self.assertIsInstance(filters.get("filters"), And)

    def test_row_kwargs(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]), limit_fields=["num"])
        kwargs = dq._rows_kwargs(QuerySpecification(
            page_index=2,
            page_size=5,
            order_by=["num"],
        ))
        self.assertIn("offset", kwargs)
        self.assertEqual(kwargs.get("offset"), 10)
        self.assertIn("limit", kwargs)
        self.assertEqual(kwargs.get("limit"), 5)
        self.assertIn("order_by", kwargs)
        self.assertEqual(kwargs.get("order_by"), ["num"])
        self.assertIn("columns", kwargs)
        self.assertEqual(kwargs.get("columns"), ["num"])

    def test_calls(self):
        dq = DataQuery(DummyQueryManager([{"num": 1}, {"num": 2}]))
        self.assertEqual(2, dq.count())
        self.assertEqual(2, dq.count_filtered(QuerySpecification()))
        results = [x for x in dq.rows(QuerySpecification())]
        self.assertEqual(len(results), 2)
        self.assertIn({"num": 1}, results)
        self.assertIn({"num": 2}, results)
