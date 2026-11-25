from gcflask.auth import BaseAuthenticationHandler, AuthError
from tests.helpers.base_test_case import BaseTestCase, sub_tests


class TestBaseAuthHandler(BaseTestCase):

    @classmethod
    def setUpClass(cls):
        cls._handler = BaseAuthenticationHandler("foo", authentication_manager=None)

    def test_display_name(self):
        self.assertEqual(self._handler.display_name(), "foo")

    def test_load_user(self):
        self.assertIsNone(self._handler.load_user("foo"))

    def test_login_page(self):
        with self.assertRaises(NotImplementedError):
            self._handler.login_page()

    def test_logout(self):
        self.assertIsNone(self._handler.logout())

    def test_attempt_password(self):
        with self.assertLogs(level="ERROR"):
            self._handler.attempt_login_from_password("foo", "bar")

    def test_attempt_password_direct(self):
        with self.assertRaises(AuthError):
            self._handler._attempt_login_from_password("foo", "bar")

    def test_attempt_redirect(self):
        with self.assertLogs(level="ERROR"):
            self._handler.attempt_login_from_redirect({})

    def test_attempt_redirect_direct(self):
        with self.assertRaises(AuthError):
            self._handler._attempt_login_from_redirect({})

    def test_attempt_request(self):
        class MockHeaderDict(dict):
            def get(self, key, default = None):
                return super().get(key, default)

        class MockRequest:
            headers = MockHeaderDict({"Authorization": "foobar"})
        with self.assertLogs("gcflask.auth.foo", level="ERROR"):
            self._handler.attempt_login_from_request(MockRequest())

    def test_attempt_request_no_header(self):
        class MockHeaderDict(dict):
            def get(self, key, default = None):
                return super().get(key, default)

        class MockRequest:
            headers = MockHeaderDict({})

        self.assertIsNone(self._handler.attempt_login_from_request(MockRequest()))

    @sub_tests([
        ("", "AUTH-1000"),
        ("foobar", "AUTH-1000"),
        (" ", "AUTH-1001"),
        ("notascheme foobar", "AUTH-1001"),
        ("bearer foobar", "AUTH-9000"),
        ("basic foobar", "AUTH-1103"),
        ("basic Zm9v0mJhcg==", "AUTH-9001"),
        ("basic Zm9vYmFy", "AUTH-1101"),
        ("basic wyh1c2VyOmZvb2Jhcg==", "AUTH-1103"),
    ])
    def test_auth_header(self, auth_header, code):
        with self.assertRaisesCoded(code):
            self._handler._attempt_login_from_auth_header(auth_header)


