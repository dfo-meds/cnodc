from gcapp.system import System, MetricsType
from tests.helpers.base_test_case import BaseTestCase


class TestSystem(BaseTestCase):

    def test_mp_on(self):
        s = System()
        s.enable_metrics(True)
        self.assertIs(s._metrics_type, MetricsType.MULTIPROCESSING)

    def test_mp_off(self):
        s = System()
        s.enable_metrics(False)
        self.assertIs(s._metrics_type, MetricsType.THREADED)

    def test_metrics_off(self):
        s = System()
        s.disable_metrics()
        self.assertIs(s._metrics_type, MetricsType.DISABLED)

    def test_register_and_init(self):
        notes = {}
        s = System()
        s.disable_metrics()

        @s.before_load
        def before_load(s):
            notes["before_load"] = 1

        @s.after_load
        def after_load(s):
            notes["after_load"] = 1

        @s.on_load
        def on_load(s):
            notes["on_load"] = 1

        s.init()
        self.assertEqual(1, notes.get("before_load", None))
        self.assertEqual(1, notes.get("after_load", None))
        self.assertEqual(1, notes.get("on_load", None))

    def test_setup(self):
        notes = {}
        s = System()
        s.disable_metrics()

        @s.before_setup
        def before_setup():
            notes["before_setup"] = 1

        @s.after_setup
        def after_setup():
            notes["after_setup"] = 1

        @s.on_setup
        def setup():
            notes["setup"] = 1

        @s.on_setup_data
        def setup_data():
            notes["setup_data"] = 1

        s.setup()
        self.assertEqual(1, notes.get("before_setup", None))
        self.assertEqual(1, notes.get("after_setup", None))
        self.assertEqual(1, notes.get("setup", None))
        self.assertEqual(1, notes.get("setup_data", None))

    def test_cleanup(self):
        notes = {}
        s = System()
        s.disable_metrics()

        @s.before_cleanup
        def before_cleanup():
            notes["before_cleanup"] = 1

        @s.after_cleanup
        def after_cleanup():
            notes["after_cleanup"] = 1

        @s.on_cleanup
        def on_cleanup():
            notes["on_cleanup"] = 1

        s.cleanup()
        self.assertEqual(1, notes.get("before_cleanup", None))
        self.assertEqual(1, notes.get("after_cleanup", None))
        self.assertEqual(1, notes.get("on_cleanup", None))

