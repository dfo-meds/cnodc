import pathlib

import click
from autoinject import injector, auto

from nodb.interface import NODB



@click.group()
def workflows(): ...


@workflows.command
@click.argument("workflow_name")
@click.argument("config_file")
@injector.inject
def update_workflow(workflow_name, config_file, nodb: NODB = auto()):
    from pipeman.programs.maintenance.util import update_workflow_from_file
    with nodb as db:
        update_workflow_from_file(workflow_name, pathlib.Path(config_file), db)


@workflows.command
@click.argument("config_directory")
def update_all_workflows(config_directory: str):
    from pipeman.programs.maintenance.util import update_all_workflows_from_directory
    update_all_workflows_from_directory(config_directory)


