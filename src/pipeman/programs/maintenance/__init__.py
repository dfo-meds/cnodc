
from autoinject import injector, auto

from gcapp.system import System
from gcclick.clicksystem import ClickSystemMixin


def init_plugin(s: System):
    from zirconium import ApplicationConfig

    @injector.inject
    def _load_from_files(config: ApplicationConfig = auto()):
        from pipeman.programs.maintenance.util import update_all_workflows_from_directory, update_all_products_from_directory
        update_all_workflows_from_directory(config.as_str("pipeman", "workflows", "config_directory"))
        update_all_products_from_directory(config.as_str("pipeman", "products", "config_directory"))

    if isinstance(s, ClickSystemMixin):
        s.register_cli("pipeman.programs.maintenance.cli.storage", "storage")
        s.register_cli("pipeman.programs.maintenance.cli.products", "products")
        s.register_cli("pipeman.programs.maintenance.cli.workflow", "workflow")
        s.register_cli("pipeman.programs.maintenance.cli.products", "products")
        s.register_cli("pipeman.programs.maintenance.cli.dbman", "db")
        s.on_setup(_load_from_files)

