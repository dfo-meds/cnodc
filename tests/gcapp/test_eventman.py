import functools

from gcapp.eventman import EventManager
from medsutil.dynamic import dynamic_name
from tests.helpers.base_test_case import BaseTestCase


class TestEventManager(BaseTestCase):

    def test_register_and_fire(self):
        x = EventManager()
        self.assertNotIn("foo", x._hooks)
        y = {
            "result": None
        }
        def bar(z, y2):
            y2["result"] = z
        x.on("foo", functools.partial(bar, y2=y))
        self.assertIn("foo", x._hooks)
        self.assertEqual(1, len(x._hooks["foo"]))
        self.assertIsNone(y.get("result"))
        x.fire("foo", "bar")
        self.assertEqual("bar", y.get("result"))

    def test_fire_exception(self):
        x = EventManager()
        def bar():
            raise ValueError()
        x.on("foo", bar)
        with self.assertRaises(ValueError):
            try:
                x.fire("foo")
            except ValueError as ex:
                self.assertEqual(1, len(ex.__notes__))
                raise

    def test_fire_exception_twice(self):
        x = EventManager()
        def bar():
            raise ValueError()
        x.on("foo", bar)
        with self.assertRaises(ValueError):
            x.fire("foo")
        self.assertIsNone(x.fire("foo"))

    def test_dynamic_callback(self):
        x = EventManager()
        x.on("foo", dynamic_name(dynamic_callback))
        self.assertIsInstance(x._hooks["foo"][0], str)
        y = {}
        x.fire("foo", "bar", y)
        self.assertEqual("bar", y.get("result", None))
        self.assertNotIsInstance(x._hooks["foo"][0], str)


def dynamic_callback(x, y2):
    y2["result"] = x