from zirconium import test_with_config, ApplicationConfig
from autoinject import injector
from gcapp.pluginman import PluginManager
from gcapp.system import System
from tests.helpers.base_test_case import BaseTestCase


class TestPluginManager(BaseTestCase):

    def setUp(self):
        import tests.gcapp.test_plugin.module_a as mod_a
        mod_a.LOADED = False

    def test_add_entry_point(self):
        x = PluginManager()
        x.discover_from_entry_point("foobar")
        self.assertIn("foobar", x._plugin_discovery_entry_points)

    def test_load_from_package(self):
        x = PluginManager()
        s = System()
        x.discover_from_package("tests.gcapp.test_plugin")
        self.assertIn("tests.gcapp.test_plugin", x._plugin_discovery_roots)
        x.init_plugins(s)
        self.assertIn("tests.gcapp.test_plugin.module_a", x.loaded_plugins)
        from tests.gcapp.test_plugin.module_a import LOADED
        self.assertIs(True, LOADED)

    def test_load_from_manual_list(self):
        x = PluginManager()
        s = System()
        x.add_plugin("tests.gcapp.test_plugin.module_a")
        self.assertIn("tests.gcapp.test_plugin.module_a", x._plugin_manual_list)
        x.init_plugins(s)
        self.assertIn("tests.gcapp.test_plugin.module_a", x.loaded_plugins)
        from tests.gcapp.test_plugin.module_a import LOADED
        self.assertIs(True, LOADED)

    def test_skip_plugin(self):
        c = injector.get(ApplicationConfig)
        c.update({"gcapp": {"plugins": {"tests.gcapp.test_plugin.module_a": "skip"}}})
        x = PluginManager()
        s = System()
        x.discover_from_package("tests.gcapp.test_plugin")
        self.assertIn("tests.gcapp.test_plugin", x._plugin_discovery_roots)
        x.init_plugins(s)
        self.assertNotIn("tests.gcapp.test_plugin.module_a", x.loaded_plugins)
        from tests.gcapp.test_plugin.module_a import LOADED
        self.assertIs(False, LOADED)

    def test_load_bad_plugin(self):
        x = PluginManager()
        s = System()
        with self.assertRaises(ValueError) as ex:
            x._load_plugin("tests.gcapp.test_plugin2.module_a", s)
        notes = ex.exception.__notes__
        self.assertEqual(1, len(notes))
        self.assertTrue("module_a" in notes[0])

