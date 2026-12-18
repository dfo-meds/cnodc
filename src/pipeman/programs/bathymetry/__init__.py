from gcapp.system import System
from gcclick.clicksystem import ClickSystemMixin


def init_plugin(s: System):
    if isinstance(s, ClickSystemMixin):
        s.register_cli("pipeman.programs.bathymetry.cli", "bathymetry")
