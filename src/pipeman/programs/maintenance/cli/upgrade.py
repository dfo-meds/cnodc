import click
from autoinject import injector, auto
from gcapp.system import System
from pipeman.programs.maintenance.util import update_database


@click.command
@injector.inject
def upgrade(s: System = auto()):
    update_database()
    s.setup()
