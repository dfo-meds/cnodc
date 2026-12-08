from contextlib import contextmanager

from flask.testing import FlaskClient

from medweb.app import create_app
from nodb.access import NODBUser
from tests.helpers.base_test_case import BaseTestCase, sub_tests
from tests.helpers.mock_containers import NODBContainer


class TestMEDWeb(BaseTestCase):

    @classmethod
    def setUpClass(cls):
        nodb = cls.real_nodb
        cls.app = create_app({
            "nodb": {
                "dbname": "nodb",
                "user": "example",
                "password": "example",
                "host": "localhost",
                "port": 5432,
            },
        })
        from autoinject import injector, auto
        from gcapp.system import System
        @injector.inject
        def _s(system: System = auto()):
            system.setup()
        _s()
        with nodb as db:
            for un, disp, em, lp, pw, roles in (
                ("user_manager", "User Manager", "foo@example.com", "en", "foobar", ["medsid_user_manager"]),
                ("pipeman_operator", "Pipeman Operator", "foo2@example.com", "en", "foobar2", ["pipeman_operator"])
            ):
                user = NODBUser(
                    username=un,
                    display=disp,
                    email=em,
                    language_pref=lp,
                )
                user.set_password(pw)
                db.insert_object(user)
                for role in roles:
                    user.assign_role(db, role)
            db.commit()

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
        with self.app.test_client() as client:
            with client.get(url) as result:
                self.assertStartsWith(result.headers.get("Location", ""), "/medsid/login")
                self.assertEqual(result.status_code, 302)


    @sub_tests([
        # Bad workflow
        "/internal/status/bad-workflow-never-will-be-real-because-why-would-i-make-it-this-long_"
    ])
    def test_four_oh_four(self, url: str):
        with self.app.test_client() as client:
            with client.get(url) as result:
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
        with self.app.test_client() as client:
            with client.get(url) as result:
                self.assertEqual(result.status_code, 403)

    @sub_tests([
        "/medsid/login",
        "/internal/status",
        # "/internal/status/workflow_name", # TODO: real workflow
        "/vocabulary/cnodc.ttl",
        "/vocabulary/eov.ttl",
        "/vocabulary/ioos.ttl",
        "/vocabulary/rstypes.ttl",
    ])
    def test_public_two_hundred(self, url: str):
        with self.app.test_client() as client:
            with client.get(url) as result:
                self.assertEqual(result.status_code, 200)

    @contextmanager
    def _make_csrf_safe_request(self, client: FlaskClient, form_url: str, data: dict):
        with client.get(form_url) as result:
            self.assertEqual(result.status_code, 200)
            import re
            csrf_token = re.search("name=\"csrf_token\"[^>]*value=\"(.*)\">", result.text)
            self.assertIsNotNone(csrf_token)
            data["csrf_token"] = csrf_token.group(1)

        with client.post(form_url, data=data, follow_redirects=True) as result:
            yield result


    def test_login_process_valid_credentials(self):
        with self.app.test_client() as client:
            with self._make_csrf_safe_request(client, "/medsid/login", data={"username": "user_manager", "password": "foobar"}) as response:
                self.assertEqual(response.status_code, 200)
                self.assertIn("/medsid/home", response.request.url)


