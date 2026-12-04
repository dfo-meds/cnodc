import datetime

from gcapp.i18n import MLString, LanguageDetector, TString, TranslationManager, TranslatableError, i18n_sort
from autoinject import injector

from gcapp.i18n.base import PlainString, MLLink, tr, dtr, format_date, DStringComposition
from tests.helpers.base_test_case import BaseTestCase, sub_tests


class DummyLanguageDetector(LanguageDetector):

    def __init__(self, preferred_option: str = "und"):
        self.option = preferred_option

    def detect_language(self, options: list[str]) -> str:
        if self.option in options:
            return self.option
        else:
            return next(iter(options))


class DummyTranslationManager(TranslationManager):

    def __init__(self, dictionary: dict[str, dict[str, str]]):
        self._dictionary = dictionary
        super().__init__()

    def get_text(
        self,
        text_key: str,
        default: str | None = None,
        _language: str | None = None,
        _context: str | None = None,
    ) -> str:
        return self._dictionary.get(_language or self.detector.detect_language(
            [x for x in self._dictionary.keys()],
        ), {}).get(text_key, text_key if default is None else default)


class TestDefaultTranslationManager(BaseTestCase):

    def test_languages(self):
        tm = TranslationManager()
        self.assertEqual(tm.supported_languages(), ["und"])

    def test_no_default(self):
        tm = TranslationManager()
        self.assertEqual(tm.get_text("foobar"), "foobar")

    def test_with_default(self):
        tm = TranslationManager()
        self.assertEqual(tm.get_text("foo", default="bar"), "bar")

    def test_language_list(self):
        tm = TranslationManager()
        self.assertEqual(tm.language_options(), {
            "und": "language.und",
        })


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

    def test_copy(self):
        s = MLString({"en": "foo"})
        copied_s = s.__copy__()
        self.assertNotEqual(id(s), copied_s)
        self.assertNotEqual(id(copied_s.language_map), s.language_map)
        self.assertEqual(str(s), str(copied_s))

    def test_sanitize(self):
        s = MLString({"en": None})
        self.assertEqual(s.language_map.get("en", None), "")

    def test_empty_render(self):
        s =  MLString({})
        self.assertEqual(str(s), "")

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

    def test_build(self):
        x = MLString({"en": "foo"})
        y = x._build()
        self.assertEqual(y.language_map, {"en": "foo"})


class TestTString(BaseTestCase):

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_copy(self):
        s = TString("foo")
        copied_s = s.__copy__()
        self.assertNotEqual(id(s), copied_s)
        self.assertEqual(str(s), str(copied_s))

    @sub_tests([
        ("", "", True),
        ("", None, True),
        ("foobar", "", False),
        ("", "foobar", False),
        ("foobar", "foobar", False)
    ], None)
    def test_empty(self, text_key: str, default: str | None, is_empty: bool):
        s = TString(text_key, default)
        self.assertIs(is_empty, s.empty())

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_translation(self):
        s = TString("foo", "zazz")
        self.assertIs(s.render(), "bar")
        self.assertIs(s.render(language="fr"), "zazz")

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_translation_null(self):
        s = TString("foo", None)
        self.assertIs(s.render(), "bar")
        self.assertIs(s.render(language="fr"), "foo")


class TestFormattableString(BaseTestCase):

    def test_plain_empty(self):
        self.assertFalse(PlainString("x").empty())

    def test_plain_bool(self):
        self.assertTrue(bool(PlainString("x")))

    def test_plain_bool_empty(self):
        self.assertFalse(bool(PlainString("")))

    def test_mod_dict(self):
        self.assertEqual(str(PlainString("{foo}bar") % {
            "foo": "zazz"
        }), "zazzbar")

    def test_mod_tuple(self):
        self.assertEqual(str(PlainString("{1}bar{0}") % ("zazz", "monkey")), "monkeybarzazz")

    def test_mod_single_int(self):
        self.assertEqual(str(PlainString("{0}bar") % 5), "5bar")

    def test_mod_single_str(self):
        self.assertEqual(str(PlainString("{0}bar") % "monkey"), "monkeybar")

    def test_format(self):
        self.assertEqual(str(PlainString("{foo}bar{0}").format("zazz", foo="monkey")), "monkeybarzazz")

    def test_format_map(self):
        self.assertEqual(str(PlainString("{foo}bar{bar}").format_map({
            "bar": "zazz",
            "foo": "monkey"
        })), "monkeybarzazz")

    def test_copy(self):
        ps = PlainString("5{}") % "6"
        copy_ps = ps.__copy__()
        self.assertEqual(str(ps), str(copy_ps))
        self.assertNotEqual(id(ps), id(copy_ps))

    def test_call(self):
        ps = PlainString("5{}") % "6"
        self.assertEqual(ps(), "56")

    @sub_tests([
        (["upper"],),
        (["lower"],),
        (["capitalize"],),
        (["casefold"],),
        (["expandtabs"],),
        (["lstrip"],),
        (["rstrip"],),
        (["strip"],),
        (["swapcase"],),
        (["title"],),
        (["lstrip", "rstrip"],),
        (["expandtabs", "casefold", "title", "swapcase"],),
        ([("center", (50,))],),
        ([("ljust", (50,))],),
        ([("rjust", (50,))],),
        ([("removeprefix", (" ",))],),
        ([("removesuffix", ("\n",))],),
        ([("replace", ("word", "character"))],),
        ([("translate", (str.maketrans("word", "1234"),))],),
    ])
    def test_transform(self, transforms: list[str | tuple[str, tuple]]):
        og = "  lower CASE words ß\t\r \n"
        ps = PlainString(og)
        ps_transformed = self.apply_transforms(ps, transforms)
        self.assertIsInstance(ps_transformed, PlainString)
        self.assertEqual(ps_transformed._string, og)
        self.assertEqual(str(ps_transformed), self.apply_transforms(og, transforms))

    @sub_tests([
        ("__len__",),
        ("isdigit",),
    ])
    def test_passthru(self, passthru: str, *args):
        og = "  lower CASE words ß\t\r \n"
        ps = PlainString(og)
        self.assertEqual(self.apply_transforms(ps, [(passthru, args)]), self.apply_transforms(og, [(passthru, args)]))

    def apply_transforms[T](self, obj: T, transforms: list[str | tuple[str, tuple]]) -> T:
        for transform in transforms:
            if isinstance(transform, str):
                obj = getattr(obj, transform)()
            else:
                obj = getattr(obj, transform[0])(*transform[1])
        return obj

    def test_failed_index_error(self):
        x = PlainString("foo{1}") % "bar"
        with self.assertRaises(IndexError) as ex:
            _ = str(x)
        notes = ex.exception.__notes__
        self.assertIn("string: foo{1}", notes)
        self.assertIn("arg [0]: bar", notes)

    def test_failed_key_error(self):
        x = PlainString("foo{bar}").format(zazz="bar")
        with self.assertRaises(KeyError) as ex:
            _ = str(x)
        notes = ex.exception.__notes__
        self.assertIn("string: foo{bar}", notes)
        self.assertIn("kwarg [zazz]: bar", notes)

    def test_failed_attribute_error(self):
        x = PlainString("foobar", _transforms=["NotAnAttributeEverLikely"])
        with self.assertRaises(AttributeError) as ex:
            _  = str(x)
        notes = ex.exception.__notes__
        self.assertIn("string: foobar", notes)
        self.assertIn("transform: NotAnAttributeEverLikely", notes)


class TestComposition(BaseTestCase):

    def test_add(self):
        a = PlainString("foo")
        b = PlainString("bar")
        x = a + b
        self.assertIsInstance(x, DStringComposition)
        self.assertIn(a, x._elements)
        self.assertIn(b, x._elements)
        self.assertEqual(str(x), "foobar")

    def test_copy(self):
        a = PlainString("foo")
        b = PlainString("bar")
        x = a + b
        copied_x = x.__copy__()
        self.assertIsInstance(copied_x, DStringComposition)
        self.assertNotEqual(id(copied_x), id(x))
        self.assertNotEqual(id(a), id(copied_x._elements[0]))
        self.assertNotEqual(id(a), id(copied_x._elements[1]))
        self.assertNotEqual(id(b), id(copied_x._elements[0]))
        self.assertNotEqual(id(b), id(copied_x._elements[1]))

    @sub_tests([
        ("foo", None, None, ["upper"], "FOO"),
        ("foo {} {}", ("bar", "zazz"), None, None, "foo bar zazz"),
        ("foo {bar}", None, {"bar": "bar"}, None, "foo bar"),
        ("foo {bar} {1} {0}", ("mork", "zazz"), {"bar": "bar"}, ["upper"], "FOO BAR ZAZZ MORK"),
    ])
    def test_render_from_args(self,
                              template: str,
                              args: list[str] | tuple[str] | None,
                              kwargs: dict | None,
                              transforms: list[str] | tuple[str] | None,
                              result: str):
        self.assertEqual(result, PlainString(
            template,
            *(args or []),
            **(kwargs or {}),
            _transforms=(transforms or []),
        ).render())


class TestMLLink(BaseTestCase):

    def test_copy(self):
        x = MLLink("https://example.com", {"en": "foo"})
        copied_x = x.__copy__()
        self.assertNotEqual(id(x), id(copied_x))
        self.assertEqual(str(x), str(copied_x))

    def test_with_link(self):
        x = MLLink("https://example.com", {"en": "foo"})
        self.assertEqual(x.render(), '<a href="https://example.com">foo</a>')

    def test_with_new_tab(self):
        x = MLLink("https://example.com", {"en": "foo"}, new_tab=True)
        self.assertEqual(x.render(), '<a href="https://example.com" target="_blank">foo</a>')


class TestTranslatedError(BaseTestCase):

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_error(self):
        x = TranslatableError("foo", 1000)
        self.assertEqual("foo", x.message_key)
        self.assertEqual(str(x), "UNKNOWN-1000: bar")


class TestTranslationFunctions(BaseTestCase):

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_translate(self):
        x = tr("foo")
        self.assertIsInstance(x, str)
        self.assertEqual(x, "bar")

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"foo": "bar"}, "fr": {"nada": "n"}}))
    def test_delayed_translate(self):
        x = dtr("foo")
        self.assertIsInstance(x, TString)
        self.assertEqual(str(x), "bar")

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"gcapp.format.no_date": "N\\A"}}))
    def test_format_date_none(self):
        x = format_date(None)
        self.assertEqual(x, "N\\A")

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"gcapp.format.": "N\\A"}}))
    def test_format_date(self):
        x = format_date(datetime.date(2015, 1, 2))
        self.assertEqual(x, "2015-01-02")

    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    @injector.with_fixture(TranslationManager, DummyTranslationManager({"en": {"gcapp.format.": "N\\A"}}))
    def test_format_datetime(self):
        x = format_date(datetime.datetime(2015, 1, 2, 3, 4, 5))
        self.assertEqual(x, "2015-01-02 03:04:05")

    def test_i18n_sort(self):
        items = [
            {"en": "One", "fr": "Un"},
            {"en": "Two", "fr": "Deux"},
            {"und": "Five"},
            "Zeus",
            None,
            {"es": "Zoot"},
            {},
        ]
        by_en = i18n_sort(items, language_order=["en", "und", "fr"])
        self.assertIsNone(by_en[0])
        self.assertEqual(by_en[1], {})
        self.assertEqual(by_en[2], {"und": "Five"})
        self.assertEqual(by_en[3], {"en": "One", "fr": "Un"})
        self.assertEqual(by_en[4], {"en": "Two", "fr": "Deux"})
        self.assertEqual(by_en[5], "Zeus")
        self.assertEqual(by_en[6], {"es": "Zoot"})
        by_fr = i18n_sort(items, language_order=["fr", "und", "en"])
        self.assertIsNone(by_fr[0])
        self.assertEqual(by_fr[1], {})
        self.assertEqual(by_fr[2], {"en": "Two", "fr": "Deux"})
        self.assertEqual(by_fr[3], {"und": "Five"})
        self.assertEqual(by_fr[4], {"en": "One", "fr": "Un"})
        self.assertEqual(by_fr[5], "Zeus")
        self.assertEqual(by_fr[6], {"es": "Zoot"})

    def test_i18n_sort_upper(self):
        items = [
            "FIVE",
            "three",
            "one",
            "1",
            "TWO"
        ]
        sorted_items = i18n_sort(items, key=str.upper)
        self.assertEqual(sorted_items, ["1", "FIVE", "one", "three", "TWO"])

    def test_i18n_sort_key(self):
        items = [
            ("FIVE", 1),
            ("three", 2),
            ("one", 3),
            ("1", 4),
            ("TWO", 5),
        ]
        sorted_items = i18n_sort(items, key=0)
        self.assertEqual(sorted_items, [
            ("1", 4),
            ("FIVE", 1),
            ("one", 3),
            ("three", 2),
            ("TWO", 5),
        ])
