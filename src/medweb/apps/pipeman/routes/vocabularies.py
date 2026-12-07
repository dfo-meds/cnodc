import re

import flask

from gcflask.i18n_url import AdvancedBlueprint

vocabularies = AdvancedBlueprint(
    "vocabularies",
    __name__,
)


@vocabularies.route_with_security("/vocabulary/<file_name>", anyone=True)
def deliver_vocabulary_file(file_name: str):
    if not re.match("^[a-z]+\\.ttl$", file_name):
        return flask.abort(404)
    from medsutil import ROOT_DIR

    return flask.send_from_directory(
        ROOT_DIR / "vocab", file_name, as_attachment=False, mimetype="text/turtle"
    )
