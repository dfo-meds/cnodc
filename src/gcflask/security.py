"""Authorization using permissions"""

import functools
import typing as t
from urllib.parse import urlparse

import flask
import flask_login as fl
import zirconium as zr
import zrlog
from autoinject import auto, injector
from werkzeug.exceptions import HTTPException

from gcapp.i18n import TranslatableError
from gcflask.auth import AuthenticationManager, AuthResult
from gcflask.user import (
    ANONYMOUS_PRIVILEGE,
    ANYONE_PRIVILEGE,
    AUTHENTICATED_PRIVILEGE,
    AnyPermission,
    AuthenticatedUser,
    PermissionType, current_user,
)
from gcflask.util import flash, flasht
from medsutil.exceptions import CodedError, ex_pretty


@injector.injectable_global
class RequestSecurity:
    """Global security handler for requests"""

    cfg: zr.ApplicationConfig = auto()

    @injector.construct
    def __init__(self):
        self._allowed_hosts = self.cfg.get(
            ("gcflask", "security", "allowed_hosts"), default=[]
        )
        self._require_https = self.cfg.as_bool(
            ("gcflask", "security", "require_https"), default=False
        )
        self._verify_referrer_for_get = self.cfg.as_bool(
            ("gcflask", "security", "verify_referrer_for_get"), default=False
        )
        self._log = zrlog.get_logger("gcflask.security")

    def is_authenticated(self) -> bool:
        """Check if the user is authenticated."""
        if flask.has_request_context():
            return fl.current_user.is_authenticated
        return False

    def require_permissions(
        self, permissions: PermissionType, require_all: bool = True
    ) -> bool:
        """Check if the user has at least one of the given permissions."""
        if flask.has_request_context():
            cu: AuthenticatedUser = fl.current_user
            if require_all:
                return cu.require_all(permissions)
            else:
                return cu.require_any(permissions)
        return False

    def check_referrer(self) -> bool:
        """Check that the referer is good."""

        if not self._allowed_hosts:
            self._log.info("Request allowed because no allowed hosts are provided")
            return True

        if not flask.has_request_context():
            self._log.info(
                "Request denied because no request context is available to check the method and referrer"
            )
            return False

        method = flask.request.method
        if method in ("HEAD", "OPTIONS"):
            self._log.info("Request allowed because method type is %s", method)
            return True

        if method in ("GET", "LIST") and not self._verify_referrer_for_get:
            self._log.info(
                "Request allowed because method type is %s and verification is disabled for GET requests",
                method,
            )
            return True

        ref = flask.request.headers.get("Referer")
        org = flask.request.headers.get("Origin")
        if org is None:
            org = ref

        if org is None:
            self._log.warning("Request denied because referrer not provided!")
            return False

        pieces = urlparse(org)
        if pieces.netloc not in self._allowed_hosts:
            self._log.warning(
                "Request denied because of bad referrer [%s]", pieces.netloc
            )
            return False

        return True

    def check_for_https(self) -> bool:
        """Check for HTTPS."""

        if not self._require_https:
            self._log.info("Request allowed because HTTPS is not required")
            return True

        if not flask.has_request_context():
            self._log.info("Request denied because no request context is available")
            return False

        pieces = urlparse(flask.request.url)
        if pieces.scheme != "https":
            self._log.warning("Request denied because it is not an HTTPS request")
            return False

        return True

    def check_access(
        self,
        required_permissions: PermissionType,
        check_referrer: bool | None = None,
        check_https: bool | None = None,
        require_any: bool = False,
    ) -> AuthResult:
        """Check all configured requirements to access the page."""
        if required_permissions and not self.require_permissions(
            required_permissions, require_any
        ):
            self._log.warning(
                "Request denied because of missing privileges: [%s]",
                required_permissions,
            )
            return AuthResult.DENY
        if check_referrer is not False and not self.check_referrer():
            return AuthResult.SPLASH
        if check_https is not False and not self.check_for_https():
            return AuthResult.SPLASH
        return AuthResult.ALLOW


class Forbidden(Exception):
    """An exception that can be raised by application code to indicate the request is Forbidden."""

    def __init__(self, result: AuthResult, is_api: bool, message: str | None = None):
        self.result = result
        self.is_api = is_api
        self.message = message or "access denied"


class RequirePermission:
    """A helper class to check permissions."""

    _auth_man: AuthenticationManager | None = None
    _rs: RequestSecurity | None = None

    @property
    def auth_man(self) -> AuthenticationManager:
        if self._auth_man is None:
            self._auth_man = injector.get(AuthenticationManager)
        return t.cast(AuthenticationManager, self._auth_man)

    @property
    def rs(self) -> RequestSecurity:
        if self._rs is None:
            self._rs = injector.get(RequestSecurity)
        return t.cast(RequestSecurity, self._rs)

    def check_access(
        self,
        required_permissions: PermissionType,
        is_api: bool = False,
        message: str | None = None,
        check_referrer: bool | None = False,
        check_https: bool | None = False,
        require_any: bool = False,
    ):
        """Checks if the current user has the necessary permissions.

        :param required_permissions: Permissions to check
        :param is_api: Set to true if the request is an API call
        :param message: The message to send if access is denied
        :param check_referrer: Include a referrer check
        :param check_https: Include an HTTPS check
        :param require_any: If set to true, require any of the permissions instead of all of them.

        :raises Forbidden: If access is denied.
        """
        result = self.rs.check_access(
            required_permissions, check_referrer, check_https, require_any
        )
        if result is not AuthResult.ALLOW:
            self.deny_permission(is_api, result, message)

    def deny_permission(
        self,
        is_api: bool,
        result: AuthResult = AuthResult.DENY,
        message: str | None = None,
    ) -> t.NoReturn:
        """Always denies permission."""
        raise Forbidden(result, is_api, message)

    def __call__[**P, Q](
        self,
        required_permissions: PermissionType | t.Callable | None = None,
        *,
        authenticated_only: bool = False,
        anonymous_only: bool = False,
        anyone: bool = False,
        check_referrer: bool | None = None,
        check_https: bool | None = None,
        is_api: bool = False,
        require_any: bool = False,
        allow_auth_header_access: bool = False,
    ) -> t.Callable[[t.Callable[P, Q]], t.Callable[P, Q]]:
        """Ensure the current user is logged in and has one of the given permissions before allowing the request.

        :param required_permissions: Permissions to check
        :param is_api: Set to true if the request is an API call
        :param check_referrer: Include a referrer check
        :param check_https: Include an HTTPS check
        :param require_any: If set to true, require any of the permissions instead of all of them.
        :param authenticated_only: Require that the user is logged in.
        :param anonymous_only: Require that the user is not logged in.
        :param anyone: The user can be logged in or not.
        :param allow_auth_header_access: Allow authentication using an Authorization header
        """
        if required_permissions is None or isinstance(required_permissions, (str, t.Sequence)):
            perms: list[str | AnyPermission] = []
            if isinstance(required_permissions, str):
                perms.append(required_permissions)
            elif isinstance(required_permissions, t.Sequence):
                perms.extend(required_permissions)
            if anonymous_only:
                perms.append(ANONYMOUS_PRIVILEGE)
            if authenticated_only:
                perms.append(AUTHENTICATED_PRIVILEGE)
            if anyone:
                perms.append(ANYONE_PRIVILEGE)

            if is_api:
                allow_auth_header_access = True

            def _decorator(func: t.Callable[P, Q]) -> t.Callable[P, Q]:
                return self._build_wrapper(
                    func, perms, allow_auth_header_access, is_api, require_any
                )

            return _decorator
        elif callable(required_permissions):
            return self._build_wrapper(required_permissions)
        else:
            raise TypeError("Invalid argument to __call__")

    def _build_wrapper[**P, Q](
        self,
        func: t.Callable[P, Q],
        required_permissions: PermissionType = None,
        allow_auth_header_access: bool = False,
        is_api: bool = False,
        require_any: bool = False,
    ) -> t.Callable[P, Q]:
        @functools.wraps(func)
        def _decorated(*args, **kwargs):
            if allow_auth_header_access and current_user().is_anonymous:
                self.auth_man.request_loader(flask.request)
            unauth: AuthResult | None = None
            try:
                self.check_access(required_permissions, is_api=is_api, require_any=require_any)
                return flask.current_app.ensure_sync(func)(*args, **kwargs)
            except Forbidden as ex:
                 unauth = ex.result
            except HTTPException as ex:
                if ex.code != 403:
                    raise
            return self.auth_man.unauthorized_handler(unauth or AuthResult.DENY, is_api_call=is_api)

        return _decorated


security_check = RequirePermission()
deny_permission = security_check.deny_permission
require_permission = security_check.check_access


# TODO: need to be able to enable/disable more detailed errors depending on the environment
def api_error_handling(func: t.Callable) -> t.Callable:
    """Wraps exceptions errors into a 500 error with an appropriate message."""

    @functools.wraps(func)
    def _inner(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as ex:
            code = ""
            if isinstance(ex, CodedError):
                code = ex.internal_code
            zrlog.get_logger("gcflask").exception(str(ex))
            return flask.jsonify(
                {
                    "error": str(ex),
                    "success": False,
                    "code": code,
                }
            ), 500

    return _inner


def web_error_handling(func: t.Callable) -> t.Callable:
    """Wraps exceptions into a 500 error with an appropriate message."""

    @functools.wraps(func)
    def _inner(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except Exception as ex:
            # TODO: better error messages when you're not an admin
            if isinstance(ex, TranslatableError):
                flasht(ex.message_key, "error")
                ex_text = ex.pretty()
            elif isinstance(ex, CodedError):
                ex_text = ex.pretty()
                flash(ex_text, "error")
            # pass-through HTTPExceptions
            elif isinstance(ex, HTTPException):
                raise
            else:
                ex_text = ex_pretty(ex)
                flash(ex_text, "error")
            zrlog.get_logger("gcflask").exception(ex_text)
            return flask.abort(500)

    return _inner
