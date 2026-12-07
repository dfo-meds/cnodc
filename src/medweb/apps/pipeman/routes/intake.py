import flask
from autoinject import injector

from gcflask.i18n_url import AdvancedBlueprint
from medweb.apps.pipeman.intake import IntakeManager

intake = AdvancedBlueprint("intake", __name__)


@intake.route_with_security("/intake", permissions="pipeman.submit_files", is_api=True)
@injector.inject
def list_available_workflows(im: IntakeManager = None):
    return im.list_workflows()


@intake.route_with_security("/intake/<workflow_name>", permissions="pipeman.submit_files", is_api=True)
@injector.inject
def workflow_info(workflow_name: str, im: IntakeManager = None):
    return im.workflow_info(workflow_name)


@intake.route_with_security("/intake/<workflow_name>", methods=["POST"], permissions="pipeman.submit_files", is_api=True)
@injector.inject
def submit_file(workflow_name: str, im: IntakeManager = None):
    return im.submit_file(
        workflow_name,
        flask.request.data,
        {x.lower(): y or "" for x, y in flask.request.headers.items()},
    )


@intake.route_with_security("/intake/<workflow_name>/<request_id>", methods=["POST"], permissions="pipeman.submit_files", is_api=True)
@injector.inject
def submit_followup_file(workflow_name: str, request_id: str, im: IntakeManager = None):
    return im.submit_file(
        workflow_name,
        flask.request.data,
        {x.lower(): y or "" for x, y in flask.request.headers.items()},
        request_id=request_id,
    )


@intake.route_with_security("/intake/<workflow_name>/<request_id>/cancel", methods=["POST"], permissions="pipeman.submit_files", is_api=True)
@injector.inject
def cancel_upload(workflow_name: str, request_id: str, im: IntakeManager = None):
    return im.cancel_upload(
        workflow_name,
        request_id,
        {x.lower(): y or "" for x, y in flask.request.headers.items()},
    )
