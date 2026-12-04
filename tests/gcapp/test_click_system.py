from gcclick.clicksystem import ClickApp, ClickSystemMixin
from tests.helpers.base_test_case import BaseTestCase


import click

CALLS = 0

@click.command
def test():
    global CALLS
    CALLS += 1


class TestClickApp(BaseTestCase):

    def setUp(self):
        global CALLS
        CALLS = 0

    def test_register_command(self):
        app = ClickApp()
        app.add_command("test", test)
        self.assertIn("test", app.list_commands(None))
        self.assertIs(app.get_command(None, "test"), test)
        with self.assertRaises(SystemExit) as ex:
            app(("test",))
        self.assertEqual(0, ex.exception.code)
        global CALLS
        self.assertEqual(1, CALLS)

    def test_update_commands(self):
        app = ClickApp()
        app.update_commands({"test": test})
        self.assertIn("test", app.list_commands(None))
        self.assertIs(app.get_command(None, "test"), test)
        with self.assertRaises(SystemExit) as ex:
            app(("test",))
        self.assertEqual(0, ex.exception.code)
        global CALLS
        self.assertEqual(1, CALLS)

    def test_get_command_no_exist(self):
        app = ClickApp()
        self.assertIsNone(app.get_command(None, "foobar"))


class TestClickSystem(BaseTestCase):

    def test_register_command(self):
        system = ClickSystemMixin()
        system.register_cli(
            "tests.gcapp.test_click_system",
            "test",
        )
        app = ClickApp()
        system.init_click_app(app)
        self.assertIn("test", app.list_commands(None))

    def test_register_command_with_alias(self):
        system = ClickSystemMixin()
        system.register_cli(
            "tests.gcapp.test_click_system",
            "test",
            "foobar"
        )
        app = ClickApp()
        system.init_click_app(app)
        self.assertNotIn("test", app.list_commands(None))
        self.assertIn("foobar", app.list_commands(None))
