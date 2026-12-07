import flask
from autoinject import injector

from gcflask.i18n_url import AdvancedBlueprint
from nodb import NODB
from nodb.workflow import NODBUploadWorkflow

status = AdvancedBlueprint("status", __name__)

# NB: we usually block these, but it would be good to add another layer of security eventually

@status.route_with_security("/internal/status", anyone=True)
@injector.inject
def dashboard(nodb: NODB):
    with nodb as db:
        processes = [
            process for process in db.fetch_processes() if process["exited"] != "Y"
        ]
        items = db.fetch_queue_summary()
        workflow_links = []
        for tag in db.fetch_queue_tags():
            workflow_links.append(
                (tag, flask.url_for("status.status", workflow_name=tag))
            )
        return flask.render_template(
            "status.html",
            title="Pipeman Status",
            processes=processes,
            items=items,
            item_keys=sorted(items.keys()),
            workflow_links=workflow_links,
        )


@status.route_with_security("/internal/status/<workflow_name>", anyone=True)
@injector.inject
def info(workflow_name, nodb: NODB):
    with nodb as db:
        workflow = NODBUploadWorkflow.find_by_name(db, workflow_name)
        if not workflow:
            return flask.abort(404)
        items = db.fetch_queue_summary(workflow_name)
        return flask.render_template(
            "workflow_status.html",
            title=workflow_name,
            items=items,
            item_keys=sorted(items.keys()),
        )
