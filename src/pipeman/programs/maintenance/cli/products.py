import pathlib

import click

from autoinject import injector, auto
from nodb.interface import NODB

@click.group()
def products(): ...


@products.command
@click.argument("product_name")
@click.argument("config_file")
@injector.inject
def update_product(product_name: str, config_file: str, nodb: NODB = auto()):
    from pipeman.programs.maintenance.util import update_product_from_file
    with nodb as db:
        update_product_from_file(product_name, pathlib.Path(config_file), db)


@products.command
@click.argument("config_directory")
def update_all_products(config_directory: str):
    from pipeman.programs.maintenance.util import update_all_products_from_directory
    update_all_products_from_directory(config_directory)
