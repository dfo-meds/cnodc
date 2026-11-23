from medsutil.countries import a3_to_a2
from tests.helpers.base_test_case import BaseTestCase


class TestCountries(BaseTestCase):

    def test_country_exists(self):
        self.assertEqual(a3_to_a2("CAN"), "CA")

    def test_country_does_not_exist(self):
        with self.assertRaises(ValueError):
            _ = a3_to_a2("foobar")