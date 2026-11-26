import datetime
import functools

from autoinject import injector
from flask_login import AnonymousUserMixin
from werkzeug.exceptions import HTTPException
from zirconium import ApplicationConfig

from gcflask.auth import BaseAuthenticationHandler, AuthError, SessionStore, AuthenticationManager, AuthResult
from gcflask.user import AuthenticatedUser
from medsutil.awaretime import AwareDateTime
from tests.helpers.base_test_case import BaseTestCase, sub_tests


def with_fake_user(unique_id: int,
                   username: str,
                   display_name: str,
                   email: str | None = None,
                   permissions: list[str] | tuple[str] | None = None):

    def _outer(func):
        @functools.wraps(func)
        def _inner(*args, **kwargs):
            import gcflask.user as user
            try:
                user._SHIM_USER = AuthenticatedUser(unique_id, username, display_name, email, permissions)
                return func(*args, **kwargs)
            finally:
                user._SHIM_USER = None
        return _inner
    return _outer


class AuthHandlerLocalRecords(BaseAuthenticationHandler):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = []

    def _create_login_record(self, *args, **kwargs):
        self.records.append((args, kwargs))


class LocalSessionStore(SessionStore):

    def __init__(self):
        super().__init__()
        self._info: dict[str, AwareDateTime] = {}
        self.current_session = None

    def _persist_session(self, session_id: str, valid_until: AwareDateTime):
        self._info[session_id] = valid_until

    def _get_session_info(self, session_id: str) -> tuple[bool, AwareDateTime | None]:
        return session_id in self._info, self._info.get(session_id, None)

    def _refresh_session(self, session_id: str, valid_until: AwareDateTime):
        self._persist_session(session_id, valid_until)

    def _invalidate_session(self, session_id: str):
        if session_id in self._info:
            del self._info[session_id]

    def _get_current_session_id(self) -> str | None:
        return self.current_session


class TestBaseAuthHandler(BaseTestCase):

    @classmethod
    def setUpClass(cls):
        cls._handler = AuthHandlerLocalRecords("foo", authentication_manager=None)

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


class TestBaseSessionStore(BaseTestCase):

    def setUp(self):
        self._session = LocalSessionStore()

    def test_no_request_dummies(self):
        self._session._set_current_session_id("")
        self._session._clear_session()
        self._session._renew_flask()
        self.assertIsNone(self._session._get_current_session_id())
        self.assertIsInstance(self._session._get_session_lifetime(), datetime.timedelta)

    def test_session_process(self):
        self.assertEqual(0, len(self._session._info))
        sess_id = self._session.create()
        self.assertEqual(1, len(self._session._info))
        self.assertIn(sess_id, self._session._info)
        self._session.current_session = sess_id
        self.assertEqual(sess_id, self._session.refresh())
        self.assertEqual(sess_id, self._session.verify_session())
        self.assertNotEqual(sess_id, self._session.invalidate())
        self.assertNotIn(sess_id, self._session._info)

    def test_clear_session_from_verify(self):
        self._session._info["foo"] = AwareDateTime(2015, 1, 2, 3, 4, 5)
        self._session.current_session = "foo"
        self.assertNotEqual("foo", self._session.verify_session())

    def test_new_session_from_verify(self):
        sess_id = self._session.verify_session()
        self.assertIn(sess_id, self._session._info)


class TestAuthenticationManagerNoFlask(BaseTestCase):

    @injector.with_fixture(SessionStore, LocalSessionStore)
    def setUp(self):

        config = injector.get(ApplicationConfig)
        config.update({
            "flask": {"SECRET_KEY": "foobar"},
        })
        self._auth_man = AuthenticationManager()
        # this is flask integrated, so we get a dummy instead so we can test the logic
        self._auth_man._get_redirect = lambda *args: args

    def test_login_view(self):
        self.assertEqual("auth.login", self._auth_man.login_view)

    def test_anon_user(self):
        self.assertIsInstance(self._auth_man.anonymous_user(), AnonymousUserMixin)

    def test_unauthorized_abort(self):
        with self.assertRaises(HTTPException) as ex:
            self._auth_man.unauthorized_handler(is_api_call=True)
        self.assertEqual(403, ex.exception.code)

    def test_unauthorized_no_login(self):
        self.assertEqual(self._auth_man.unauthorized_handler(AuthResult.DENY), ("auth.login", True))

    @with_fake_user(1, "foobar", "Foo Bar")
    def test_unauthorized_splash(self):
        self.assertEqual(self._auth_man.unauthorized_handler(AuthResult.SPLASH), ("base.splash", True))

    @with_fake_user(1, "foobar", "Foo Bar")
    def test_unauthorized_deny(self):
        self.assertEqual(self._auth_man.unauthorized_handler(AuthResult.DENY), ("base.home", False))





