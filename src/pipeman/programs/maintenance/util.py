import pathlib

import yaml
import zrlog
from autoinject import injector, auto

from medsutil.exceptions import CodedError
from nodb import NODB
from nodb.controller import NODBPostgresController
from nodb.interface import NODBInstance, LockType
from nodb.products import ProductDefinition
from nodb.workflow import NODBUploadWorkflow


class MaintenanceUpdateError(CodedError):
    CODE_SPACE = "MAINTENANCE"


@injector.inject
def update_all_workflows_from_directory(config_directory: str, nodb: NODB = auto()):
    if not config_directory:
        raise MaintenanceUpdateError("Configuration directory not specified", 1000)
    p = pathlib.Path(config_directory)
    if not p.exists():
        raise MaintenanceUpdateError(f"Configuration directory {config_directory} does not exist", 1001)
    if not p.is_dir():
        raise MaintenanceUpdateError(f"Configuration directory {config_directory} is not a directory", 1002)
    with nodb as db:
        for f in p.iterdir():
            if f.name.endswith(".yaml"):
                update_workflow_from_file(f.name[:-5], f, db)
            elif f.name.endswith(".yml"):
                update_workflow_from_file(f.name[:-4], f, db)


def update_workflow_from_file(
    workflow_name: str, config_file: pathlib.Path, db: NODBInstance
):
    if not config_file.exists():
        raise MaintenanceUpdateError(f"Configuration file {config_file} does not exist", 1100)
    config = {}
    with open(config_file, "r") as h:
        config = yaml.safe_load(h) or {}
    existing = NODBUploadWorkflow.find_by_name(
        db, workflow_name, lock_type=LockType.FOR_NO_KEY_UPDATE
    )
    if existing:
        zrlog.get_logger("pipeman.maintenance.workflows").notice(
            "Updating workflow %s from %s", workflow_name, config_file
        )
        existing.set_config(config)
        db.update_object(existing)
        db.commit()
    else:
        zrlog.get_logger("pipeman.maintenance.workflows").notice(
            "Creating workflow %s from %s", workflow_name, config_file
        )
        existing = NODBUploadWorkflow(workflow_name=workflow_name)
        existing.is_active = True
        existing.set_config(config)
        db.insert_object(existing)
        db.commit()

def update_all_products_from_directory(
        config_directory: str | pathlib.Path,
        nodb: NODB = auto()
):
    if not config_directory:
        raise MaintenanceUpdateError("Configuration directory not specified", 2000)
    p = pathlib.Path(config_directory)
    if not p.exists():
        raise MaintenanceUpdateError(f"Configuration directory {config_directory} does not exist", 2001)
    if not p.is_dir():
        raise MaintenanceUpdateError(f"Configuration directory {config_directory} is not a directory", 2002)
    with nodb as db:
        for f in p.iterdir():
            if f.name.endswith(".yaml"):
                update_product_from_file(f.name[:-5], f, db)
            elif f.name.endswith(".yml"):
                update_product_from_file(f.name[:-4], f, db)

def update_product_from_file(
    product_name: str, product_file: pathlib.Path, db: NODBInstance
):
    if not product_file.exists():
        raise MaintenanceUpdateError(f"Product file {product_file} does not exist", 2100)
    if not product_file.is_file():
        raise MaintenanceUpdateError(f"Product file {product_file} is not a file", 2101)
    config = {}
    with open(product_file, "r") as h:
        config = yaml.safe_load(h) or {}
    existing = ProductDefinition.find_by_name(db, product_name)
    if not existing:
        zrlog.get_logger("cli.upgrade.products").info(
            "Creating product %s", product_name
        )
        pdef = ProductDefinition(product_name=product_name)
        pdef.update_from_config(config)
        db.insert_object(pdef)
        db.commit()
    else:
        zrlog.get_logger("cli.upgrade.products").info(
            "Updating product %s", product_name
        )
        existing.update_from_config(config)
        db.update_object(existing)
        db.commit()


def update_database():
    zrlog.get_logger("pipeman.maintenance.upgrade").notice("Checking for database updates")
    pgc = NODBPostgresController()
    with pgc as db:
        from nodb._upgrade import Upgrader

        ug = Upgrader(db)
        ug.upgrade()
