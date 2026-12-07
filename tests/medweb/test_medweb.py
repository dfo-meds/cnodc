from medweb.app import create_app
from tests.helpers.base_test_case import BaseTestCase, sub_tests
from tests.helpers.mock_containers import NODBContainer


class TestMEDWeb(BaseTestCase):

    @classmethod
    def setUpClass(cls):
        cls.start_container(NODBContainer())
        cls.app = create_app({
            "nodb": {
                "dbname": "nodb",
                "user": "example",
                "password": "example",
                "host": "localhost",
                "port": 5432,
            }
        })
        cls.client = cls.app.test_client()

    @sub_tests([

        # Basic access stuff
        "/medsid/logout",
        "/medsid/me",
        "/medsid/me/edit",
        "/medsid/me/change-password",

        # User management
        "/medsid/users",
        "/medsid/users/create",
        "/medsid/users/some_user_name",  # TODO: pick an actual username
        "/medsid/users/some_user_name/edit",
        "/medsid/users/some_user_name/reset",
    ])
    def test_protected_redirect(self, url: str):
        with self.client.get(url) as result:
            self.assertStartsWith(result.headers.get("Location", ""), "/medsid/login")
            self.assertEqual(result.status_code, 302)


    @sub_tests([
        # Bad workflow
        "/internal/status/bad-workflow-never-will-be-real-because-why-would-i-make-it-this-long_"
    ])
    def test_four_oh_four(self, url: str):
        with self.client.get(url) as result:
            self.assertEqual(result.status_code, 404)

    @sub_tests([
        "/internal/queues/ready",
        "/internal/working",
        "/internal/platforms",
        "/internal/platforms/search",
        "/intake",
        "/medsid/ajax/users",
        # "/intake/<workflow_name>",  # TODO: pick an actual workflow

    ])
    def test_protected_raise_four_oh_three(self, url: str):
        with self.client.get(url) as result:
            self.assertEqual(result.status_code, 403)

    @sub_tests([
        "/internal/status",
        # "/internal/status/workflow_name", # TODO: real workflow
        "/vocabulary/cnodc.ttl",
        "/vocabulary/eov.ttl",
        "/vocabulary/ioos.ttl",
        "/vocabulary/rstypes.ttl",
    ])
    def test_public_two_hundred(self, url: str):
        with self.client.get(url) as result:
            self.assertEqual(result.status_code, 200)

