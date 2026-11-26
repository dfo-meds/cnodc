"""User class."""

import typing as t

import flask_login as fl

from medsutil.awaretime import AwareDateTime

ADMIN_PRIVILEGE = "__admin__"
""" Accessible by administrators only. """

ANONYMOUS_PRIVILEGE = "__anonymous__"
""" Accessible by anonymous users only. """

ANYONE_PRIVILEGE = "__anyone__"
""" Accessible by anyone. """

AUTHENTICATED_PRIVILEGE = "__authenticated__"
""" Accessible by authenticated users only. """

_SHIM_USER: AuthenticatedUser | None = None


class AnyPermission:
    """Groups a list of permissions, of which the user must have at least one."""

    def __init__(self, permissions: t.Sequence[str | AnyPermission]):
        self.permissions: t.Sequence[PermissionType] = permissions


PermissionType = AnyPermission | str | t.Sequence[str | AnyPermission] | None


class BaseUserMixin:
    """Mixin for users within gcflask."""

    def __init__(
        self,
        display_name: str | None = None,
        email: str | None = None,
        permissions: t.Iterable[str] | None = None,
        **extras,
    ):
        super().__init__()
        self._permissions: set[str] = set(permissions or [])
        self._permissions.add(ANYONE_PRIVILEGE)
        self._email = email or None
        self._display = display_name or None
        self._extras = extras

    @property
    def email(self) -> str:
        """The user's email address."""
        return self._email or ""

    @property
    def display_name(self) -> str:
        """The user's display name."""
        return self._display or ""

    @property
    def is_admin(self) -> bool:
        """Returns true if the user is an administrator."""
        return ADMIN_PRIVILEGE in self._permissions

    @property
    def permissions(self) -> set[str]:
        """Returns the set of permissions the user has."""
        return self._permissions

    def require_all(self, permissions: PermissionType) -> bool:
        """Checks if the user has all of the given permission(s)."""
        if (not permissions) or self.is_admin:
            return True
        perms = (
            [permissions]
            if isinstance(permissions, (str, AnyPermission))
            else permissions
        )
        for x in perms:
            if isinstance(x, str):
                if "|" in x:
                    if not self.require_any([x.strip() for x in x.split("|")]):
                        return False
                elif x not in self._permissions:
                    return False
            elif isinstance(x, AnyPermission) and not self.require_any(x.permissions):
                return False
        return True

    def require_any(self, permissions: PermissionType) -> bool:
        """Checks if the user has any of the given permission(s)."""
        if (not permissions) or self.is_admin:
            return True
        perms = (
            [permissions]
            if isinstance(permissions, (str, AnyPermission))
            else permissions
        )
        for x in perms:
            if (
                isinstance(x, str)
                and x in self._permissions
                or isinstance(x, AnyPermission)
                and self.require_any(x.permissions)
            ):
                return True
        return False

    def last_login_success_time(self) -> AwareDateTime | None:
        """Retrieves the last time the user logged in."""
        dt = self.user_property("last_success", None)
        if dt is not None:
            return AwareDateTime.fromisoformat(dt)
        return None

    def last_login_error_time(self) -> AwareDateTime | None:
        """Retrieves the last time the user attempted to login and failed."""
        dt = self.user_property("last_error", None)
        if dt is not None:
            return AwareDateTime.fromisoformat(dt)
        return None

    def last_login_success_ip(self) -> str:
        """Retrieves the IP address that the user last logged in from."""
        return str(self.user_property("last_success_ip", "") or "")

    def last_login_error_ip(self) -> str:
        """Retrieves the IP address that the user last attempted to login from and failed."""
        return str(self.user_property("last_error_ip", "") or "")

    def total_errors_since_last_login(self) -> int:
        """Retrieves the total number of failed login attempts since the last success."""
        return int(self.user_property("total_errors", 0))

    def user_property(self, name: str, default=None):
        """Retrieve the value of an extra user property as set by the authentication system."""
        try:
            return self._extras[name]
        except KeyError:
            return default


class AuthenticatedUser(BaseUserMixin, fl.UserMixin):
    """Represents an authenticated user."""

    def __init__(
        self,
        unique_id: int,
        username: str,
        display_name: str,
        email: str | None = None,
        permissions: t.Iterable[str] | None = None,
        **extras,
    ):
        """

        :param unique_id: The unique database identifier for this user.
        :param username: The user's username.
        :param display_name: The user's name as they'd like it displayed.
        :param email: The user's email address
        :param permissions: A set of permissions that the user has.
        :param extras: Additional data about the user.
        """
        super().__init__(display_name, email, permissions, **extras)
        self._unique_id = unique_id
        self._username = username
        self._permissions.add(AUTHENTICATED_PRIVILEGE)

    def get_username(self) -> str:
        return self._username

    def get_id(self) -> int:
        return self._unique_id


class AnonymousUser(fl.AnonymousUserMixin, BaseUserMixin):
    """Anonymous implementation of the AuthenticatedUser."""

    def __init__(self):
        super().__init__(permissions=[ANONYMOUS_PRIVILEGE])

    def get_username(self) -> str:
        return "__anonymous__"


def current_user() -> AuthenticatedUser | AnonymousUser:
    import flask
    import flask_login

    if flask.has_request_context():
        return flask_login.current_user

    # this is for testing only!
    global _SHIM_USER
    if _SHIM_USER:
        return _SHIM_USER
    return AnonymousUser()
