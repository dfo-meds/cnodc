from gcapp.i18n import TomlTranslationManager, YamlTranslationManager, LanguageDetector
from tests.helpers.base_test_case import BaseTestCase
from autoinject import injector
from tests.gcapp.test_i18n import DummyLanguageDetector


class TestTomlTranslator(BaseTestCase):

    @classmethod
    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    def setUpClass(cls):
        cls.translator = TomlTranslationManager(
            [str(cls.data_file_path("translations").absolute())]
        )

    def test_supported_languages(self):
        self.assertEqual(self.translator.supported_languages(), ["en"])

    def test_get_text_with_lang_detector(self):
        self.assertEqual(self.translator.get_text("foo.bar"), "one")

    def test_get_text(self):
        self.assertEqual(self.translator.get_text("foo.bar", _language="en"), "one")
        self.assertEqual(self.translator.get_text("foo.zazz", _language="en"), "two")
        self.assertEqual(self.translator.get_text("foo2.zazz.py", _language="en"), "three")

    def test_get_text_no_default(self):
        self.assertEqual(self.translator.get_text("foo.bar.none", _language="en"), "foo.bar.none")

    def test_get_text_other_language(self):
        self.assertEqual(self.translator.get_text("foo.bar", _language="fr"), "foo.bar")

    def test_get_text_with_default(self):
        self.assertEqual(self.translator.get_text("foo.bar.none", _language="en", default="mork"), "mork")


class TestYamlTranslator(BaseTestCase):

    @classmethod
    @injector.with_fixture(LanguageDetector, DummyLanguageDetector("en"))
    def setUpClass(cls):
        cls.translator = YamlTranslationManager(
            [str(cls.data_file_path("translations").absolute())]
        )

    def test_supported_languages(self):
        self.assertEqual(self.translator.supported_languages(), ["en"])

    def test_get_text_with_lang_detector(self):
        self.assertEqual(self.translator.get_text("foo.bar"), "one")

    def test_get_text(self):
        self.assertEqual(self.translator.get_text("foo.bar", _language="en"), "one")
        self.assertEqual(self.translator.get_text("foo.zazz", _language="en"), "two")
        self.assertEqual(self.translator.get_text("foo2.zazz.py", _language="en"), "three")

    def test_get_text_no_default(self):
        self.assertEqual(self.translator.get_text("foo.bar.none", _language="en"), "foo.bar.none")

    def test_get_text_other_language(self):
        self.assertEqual(self.translator.get_text("foo.bar", _language="fr"), "foo.bar")

    def test_get_text_with_default(self):
        self.assertEqual(self.translator.get_text("foo.bar.none", _language="en", default="mork"), "mork")
