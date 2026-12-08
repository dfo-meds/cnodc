from autoinject import injector, auto

from gcflask.auth import AuthenticationManager
from gcflask.i18n_url import AdvancedBlueprint

auth = AdvancedBlueprint("auth", __name__, url_prefix="/medsid")


@auth.route_with_security("/login", methods=["GET", "POST"], anonymous_only=True)
@injector.inject
def login(am: AuthenticationManager = auto()):
    return am.endpoint_login()


@auth.route_with_security("/login/<handler>", methods=["GET", "POST"], anonymous_only=True)
@injector.inject
def login_for_handler(handler: str, am: AuthenticationManager = auto()):
    return am.endpoint_login_for_handler(handler)


@auth.route_with_security("/logout", authenticated_only=True)
@injector.inject
def logout(am: AuthenticationManager = auto()):
    return am.endpoint_logout()
