import os
import pathlib
import traceback

import click


@click.group()
def gliders():
    pass


@gliders.command
@click.argument("original_file")
@click.argument("output_file")
def convert(original_file, output_file):
    from pipeman.programs.glider.ego_convert import OpenGliderConverter

    OpenGliderConverter.build().convert(original_file, output_file)


@gliders.command
@click.argument("original_dir")
@click.argument("output_dir")
def convert_all(original_dir, output_dir):
    from pipeman.programs.glider.ego_convert import (
        OpenGliderConverter,
        validate_ego_glider_file,
    )

    out_dir = pathlib.Path(output_dir)
    out_dir.mkdir(exist_ok=True, parents=True)
    for file in os.scandir(original_dir):
        if not file.name.endswith(".nc"):
            continue
        out_path = out_dir / file.name
        if out_path.exists():
            continue
        try:
            validate_ego_glider_file(file.path, {}, file.name)
            OpenGliderConverter.build().convert(file.path, out_path)
        except KeyboardInterrupt:
            out_path.unlink(True)
            raise
        except Exception as ex:
            print(f"Error when converting {file.name}")
            with open(out_dir / f"{file.name}.error.txt", "w") as h:
                h.write(f"{type(ex)}: {ex!s}\n")
                h.write(traceback.format_exc())
            out_path.unlink(True)


@gliders.command
@click.argument("original_file")
@click.argument("output_file")
def dump_metadata(original_file, output_file):
    from medsutil import json
    from pipeman.programs.glider.ego_convert import OpenGliderConverter

    with open(output_file, "wb", encoding="utf-8") as h:
        h.write(
            json.dumpb(
                OpenGliderConverter.build()
                .extend_metadata(original_file)
                .build_request_body()
            )
        )
