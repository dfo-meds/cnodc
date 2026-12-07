import flask

from gcflask.i18n_url import AdvancedBlueprint

base = AdvancedBlueprint("base", __name__, url_prefix="/medsid")


@base.route_with_security("/", anyone=True, check_referrer=False)
def splash():
    return flask.render_template("splash.html")


@base.route_with_security("/home", anyone=True)
def home():
    return flask.render_template("home.html")
