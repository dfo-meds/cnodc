from tests.helpers.base_test_case import BaseTestCase, sub_tests
from gcapp import boot
from autoinject import injector
import pathlib
import os

me = pathlib.Path(__file__).parent.absolute()
test_path = str(me)
test_bad_path = str(me / "not-a-directory-ever")

class TestBootUp(BaseTestCase):

    @sub_tests([
        (".", None, ""),
        ("~", [], ""),
        (test_path, [test_path], ""),
        (test_path, None, f"{test_path};foobar"),
        (test_bad_path, [test_bad_path], ""),
        (test_bad_path, None, f"{test_bad_path};foobar"),
    ])
    def test_config_path_defaults(self, default: str, extras: list[str] | None, env: str):
        original = os.environ.get("GCAPP_CONFIG_DIRECTORIES", None)
        try:
            os.environ["GCAPP_CONFIG_DIRECTORIES"] = env
            x = [x for x in boot._config_paths(extras)]
            full_path = pathlib.Path(default).expanduser().resolve().absolute()
            if full_path.exists():
                self.assertIn(full_path, x)
            else:
                self.assertNotIn(full_path, x)
        finally:
            if original is None:
                del os.environ["GCAPP_CONFIG_DIRECTORIES"]
            else:
                os.environ["GCAPP_CONFIG_DIRECTORIES"] = original
