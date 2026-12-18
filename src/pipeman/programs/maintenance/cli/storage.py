import click
from autoinject import injector, auto

from medsutil.storage import StorageController
from medsutil.storage.interface import PathType


@click.group()
def storage():
    ...


@storage.command()
@click.argument("file")
@click.argument("metadata_str")
@injector.inject
def set_metadata(file: str,
                 metadata_str: str,
                 storage_controller: StorageController = auto()):
    metadata = {}
    for piece in metadata_str.split(';'):
        pieces = piece.split("=", maxsplit=1)
        metadata[pieces[0]] = pieces[1]
    with storage_controller.handle(file) as handle:
        handle.set_metadata(metadata)


@storage.command()
@click.argument("directory")
@click.argument("metadata_str")
@click.option("-p", "--pattern", default="*.*")
@click.option("-r", "--recursive", is_flag=True, default=False)
@injector.inject
def set_metadata_all(directory: str,
                     metadata_str: str,
                     pattern: str = "*.*",
                     recursive: bool = False,
                     storage_controller: StorageController = auto()):
    metadata = {}
    for piece in metadata_str.split(';'):
        pieces = piece.split("=", maxsplit=1)
        metadata[pieces[0]] = pieces[1]
    with storage_controller.handle(directory) as handle:
        for file in handle.search(pattern, recursive, path_types=PathType.FILE):
            file.set_metadata(metadata)
