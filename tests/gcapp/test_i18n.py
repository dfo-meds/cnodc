from gcapp.i18n import MLString, LanguageDetector
from autoinject import injector
from tests.helpers.base_test_case import BaseTestCase, sub_tests


class DummyLanguageDetector(LanguageDetector):

    def __init__(self, preferred_option: str = "und"):
        self.option = preferred_option

    def detect_language(self, options: list[str]) -> str:
        if self.option in options:
            return self.option
        else:
            return next(iter(options))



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

    def test_keys(self):
        s = MLString({"en": "foo", "fr": ""})
        self.assertIn("en", s.keys())
        self.assertNotIn("und", s.keys())

    def test_length(self):
        s = MLString({"en": ""})
        self.assertEqual(1, len(s))

    def test_get(self):
        s = MLString({"en": "foo"})
        self.assertEqual("foo", s["en"])

    def test_get_no_item(self):
        s = MLString({"en": "foo"})
        with self.assertRaises(KeyError):
            _ = s["und"]

    def test_get_not_a_str(self):
        s = MLString({"en": "foo"})
        with self.assertRaises(KeyError):
            _ = s[self]

    def test_contains(self):
        s = MLString({"en": "foo"})
        self.assertIn("en", s)
        self.assertNotIn("und", s)

    def test_iter(self):
        s = MLString({"en": "foo"})
        keys = [x for x in s]
        self.assertEqual(keys, ["en"])

    @sub_tests([
        ({"en": "foobar"}, "en", None, "foobar"),
        ({"en": "foobar", "fr": "le foobar"}, "fr", "en", "foobar"),
    ])
    def test_render(self, lmap: dict | str, detected_language: str, forced_language: str | None, expected_output: str):

        @injector.with_fixture(LanguageDetector, DummyLanguageDetector(detected_language))
        def _run_test(lmap2, forced_language2, expected_output2):
            s = MLString(lmap2)
            self.assertEqual(expected_output2, s.render(language=forced_language2))

        _run_test(lmap, forced_language, expected_output)


