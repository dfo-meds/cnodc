from zirconium import ApplicationConfig

from gcapp.boot_util import init_overrides
from medsutil.dynamic import dynamic_name
from tests.helpers.base_test_case import BaseTestCase
from autoinject import injector

@injector.injectable
class MockBase: ...


class MockOverride: ...

class MockOverride2: ...

class MockOverride3:
    def __init__(self, x: int):
        self.x = x



class TestInjectionOverrides(BaseTestCase):

    @injector.test_case
    def test_overrides_from_config(self):
        config = injector.get(ApplicationConfig)
        config.update({
            "autoinject": {
                dynamic_name(MockBase): dynamic_name(MockOverride),
            }
        })
        init_overrides()
        x = injector.get(MockBase)
        self.assertIsInstance(x, MockOverride)

    @injector.test_case
    def test_override_from_dict_str(self):
        init_overrides({
            dynamic_name(MockBase): dynamic_name(MockOverride2),
        })
        x = injector.get(MockBase)
        self.assertIsInstance(x, MockOverride2)

    @injector.test_case
    def test_override_from_dict_dict(self):
        init_overrides({
            dynamic_name(MockBase): {
                "class_name": dynamic_name(MockOverride3),
                "args": [5],
            }
        })
        x = injector.get(MockBase)
        self.assertIsInstance(x, MockOverride3)
        self.assertEqual(x.x, 5)