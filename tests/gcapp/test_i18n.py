from gcapp.i18n import MLString
from tests.helpers.base_test_case import BaseTestCase, sub_tests


class TestMLString(BaseTestCase):

    @sub_tests([
        ("", True),
        ({}, True),
        ({"en": ""}, True),
        ({"en": "", "fr": "", "und": ""}, True),
        ("no", False),
        ("False", False),
        ("0", False),
        (0, False),
        ({"en": 0}, False),
        ({"en": "", "fr": "foo"}, False),
    ], None)
    def test_empty(self, lmap: dict | str, is_empty: bool):
        s = MLString(lmap)
        self.assertIs(is_empty, s.empty())
