"""
Helper functions for boot
"""

import logging
import sys
import typing as t

import zirconium as zr
import zrlog
from autoinject import auto, injector


@injector.inject
def init_system_logging(version_no: str | None = None):
    """Initiates the logging sub-system with a version number that can be added to logging messages."""
    # Setup logging
    for h in logging.getLogger().handlers:
        logging.getLogger().removeHandler(h)
    zrlog.init_logging()
    zrlog.set_default_extra("version", version_no or "unknown")

    # Setup additional info
    from gcapp.requestinfo import RequestInfo

    @injector.inject
    def _init_rinfo(rinfo: RequestInfo = None):
        rinfo.set_logging_defaults()
        rinfo.set_logging_extras_system()

    _init_rinfo()


@injector.inject
def init_overrides(
    overrides: dict[str | type, str | type | t.Callable | dict] | None = None,
    config: zr.ApplicationConfig = auto(),
):
    """Overrides default objects with declared subclasses as required."""
    if not overrides:
        overrides = {}
    overrides.update(config.get("autoinject", default={}))
    if overrides:
        for cls_name, cls_def in overrides.items():
            cls_def = overrides[cls_name]
            if isinstance(cls_def, dict):
                # Need to make sure we don't modify the original
                cls_def = {x: y for x, y in cls_def.items()}
                target = cls_def.pop("class_name")
                args = cls_def.pop("args", [])
                if "weight" not in cls_def:
                    cls_def["weight"] = sys.maxsize
                injector.override(
                    cls_name, target, *args, **cls_def
                )
            else:
                injector.override(cls_name, cls_def)
