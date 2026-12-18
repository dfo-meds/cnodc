import csv
import json
import os
import pathlib
import shutil
import tempfile
import typing as t
from urllib.parse import quote

DIR = pathlib.Path(__file__).absolute().parent


def map_group_for_tests(group_human_name: str):
    """Convert the name of a group in the spreadsheet to the programmatic term."""
    if group_human_name == "Metadata (Record)":
        return "child_record"
    elif group_human_name == "Metadata (Element)":
        return "element"
    elif (
        group_human_name == "Metadata (Platform)"
        or group_human_name == "Metadata (Mission)"
        or group_human_name == "Metadata (Parent)"
        or group_human_name == "Metadata (Product)"
    ):
        return "parent_record"
    elif group_human_name == "Metadata (Recordset)":
        return "recordset"
    return group_human_name.lower()


def map_group(group_human_name: str):
    """Convert the name of a group in the spreadsheet to the programmatic term."""
    if group_human_name == "Metadata (Record)":
        return "metadata:record"
    elif group_human_name == "Metadata (Element)":
        return "metadata:element"
    elif group_human_name == "Metadata (Platform)":
        return "metadata:platform"
    elif group_human_name == "Metadata (Mission)":
        return "metadata:mission"
    elif group_human_name == "Metadata (Parent)":
        return "metadata:parent"
    elif group_human_name == "Metadata (Product)":
        return "metadata:product"
    elif group_human_name == "Metadata (Recordset)":
        return "metadata:recordset"
    return group_human_name.lower()


def map_vocab(vocab_name: str):
    """Convert the name of a vocabulary to the prefix in TTL."""
    if vocab_name == "BUFR v4":
        return "bufr4"
    elif vocab_name == "BODC":
        return "p01"
    elif vocab_name == "MEDS PCODE":
        return "pcode"
    elif vocab_name == "Ocean Gliders":
        return "og1"
    return vocab_name


def map_map_type(map_type: str):
    """Convert the name of a type of match to the SKOS keyword."""
    if map_type == "Exact":
        return "exactMatch"
    elif map_type == "Narrower":
        return "narrowerMatch"
    elif map_type == "Broader":
        return "broaderMatch"
    elif map_type == "Related":
        return "relatedMatch"
    return map_type.replace(" ", "")


def map_data_type(dtype: str):
    """Map a data type word to the TTL element to be used."""
    if dtype == "datetime":
        return "xsd:dateTimeStamp"
    elif dtype == "list":
        return "cnodc:List"
    elif dtype == "text":
        return "xsd:string"
    elif dtype == "duration":
        return "cnodc:Duration"
    elif dtype == "element":
        return "cnodc:Element"
    elif dtype in ("decimal", "integer", "date"):
        return f"xsd:{dtype.lower()}"
    else:
        raise ValueError(f"Invalid data type {dtype}")


def read_lines_csv(file_path, header0: str) -> t.Generator[dict]:
    with open(file_path, "r", encoding="utf-8-sig") as h:
        header = None
        reader = csv.reader(h)
        for row in reader:
            if not row:
                continue
            if row[0] == header0:
                header = row
                continue
            if not header:
                raise ValueError("Missing header row")
            yield {
                header[idx]: row[idx]
                for idx in range(0, min(len(header), len(row)))
            }


def sanitize(s):
    return quote(s)


# Load all the mapping files (they're sorted by vocabulary)
maps = {}
for file in os.scandir(DIR / "data" / "mappings"):
    # Only look at CSV files
    if file.name.endswith(".csv"):
        for row in read_lines_csv(file.path, "Element Short Name"):
            element_name = row.get("Element Short Name")
            vocab_name = row.get("Vocabulary")
            if element_name not in maps:
                maps[element_name] = {}
            if vocab_name not in maps[element_name]:
                maps[element_name][vocab_name] = []
            maps[element_name][vocab_name].append((row.get("Type"), row.get("Code")))


with tempfile.TemporaryDirectory() as temp_dir:
    temp_dir_path = pathlib.Path(temp_dir).absolute()
    # We'll write to a temporary file to make sure we don't overwrite the good file with one with an error in it.
    temp_file = temp_dir_path / "cnodc.ttl.temp"
    temp_eov = temp_dir_path / "eov.ttl.temp"
    temp_ioos = temp_dir_path / "ioos.ttl.temp"
    temp_rs = temp_dir_path / "rstypes.ttl.temp"

    with open(temp_ioos, "w", encoding="utf-8") as output:
        output.write(
            "@prefix ioos: <http://cnodc-cndoc.dfo-mpo.gc.ca/ocproc2/ioos.ttl#> .\n"
        )
        output.write("@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n")
        output.write("@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n\n")
        output.write("ioos:ioosCategories rdf:type skos:ConceptScheme .\n")

        # Write out all the IOOS categories
        for row in read_lines_csv(DIR / "data" / "ioos_categories.csv", "Short Name"):
            output.write("\n")
            # Concept name
            output.write(f"ioos:{sanitize(row.get("Short Name"))} rdf:type skos:Concept ;\n")
            # English & French labels
            output.write(f'  skos:prefLabel "{row.get("English Name")}"@en ;\n')
            if row.get("French Name", ""):
                output.write(f'  skos:prefLabel "{row.get("French Name")}"@fr ;\n')
            # Additional documentation
            if row.get("English Description"):
                output.write(f'  skos:documentation "{row.get("English Description")}"@en ;\n')
            if row.get("French Description"):
                output.write(f'  skos:documentation "{row.get("French Description")}"@fr ;\n')
            # Add it to the scheme
            output.write("  skos:inScheme ioos:ioos_categories .\n")

    with open(temp_eov, "w", encoding="utf-8") as output:
        output.write(
            "@prefix eov: <http://cnodc-cndoc.dfo-mpo.gc.ca/ocproc2/eov.ttl#> .\n"
        )
        output.write("@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n")
        output.write("@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n\n")
        output.write("eov:essentialOceanVariables rdf:type skos:ConceptScheme .\n")

        # Write out all the EOVs
        for row in read_lines_csv(DIR / "data" / "cioos_eovs.csv", "Short Name"):
            output.write("\n")
            # Concept name
            output.write(f"eov:{sanitize(row.get("Short Name"))} rdf:type skos:Concept ;\n")
            # English & French labels
            output.write(f'  skos:prefLabel "{row.get("English Name")}"@en ;\n')
            if row.get("French Name", ""):
                output.write(f'  skos:prefLabel "{row.get("French Name")}"@fr ;\n')
            # Additional documentation
            if row.get("English Description", ""):
                output.write(f'  skos:documentation "{row.get("English Description")}"@en ;\n')
            if row.get("French Description", ""):
                output.write(f'  skos:documentation "{row.get("French Description")}"@fr ;\n')
            # Add it to the scheme
            output.write("  skos:inScheme eov:essentialOceanVariables .\n")

    with open(temp_rs, "w", encoding="utf-8") as output:
        output.write(
            "@prefix rstypes: <http://cnodc-cndoc.dfo-mpo.gc.ca/ocproc2/rstypes.ttl#> .\n"
        )
        output.write("@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n")
        output.write(
            "@prefix cnodc: <http://cnodc-cndoc.dfo-mpo.gc.ca/ocproc2/cnodc.ttl#> .\n"
        )
        output.write("@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .\n")
        output.write("@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .\n\n")

        output.write("rstypes:recordSetTypes rdf:type skos:ConceptScheme .\n\n")

        output.write("rstypes:requireCoordinate rdf:type rdf:Property ;\n")
        output.write("  rdfs:domain rstypes:recordSetTypes ;\n")
        output.write("  rdfs:range skos:Literal .\n")

        for row in read_lines_csv(DIR / "data" / "rs_types.csv", "Short Name"):
            output.write("\n")
            # element name
            output.write(f"rstypes:{sanitize(row.get("Short Name"))}  rdf:type skos:Concept ;\n")
            # labels
            output.write(f'  skos:prefLabel "{row.get("English Label")}"@en ;\n')
            if row.get("French Label", ""):
                output.write(f'  skos:prefLabel "{row.get("French Label")}"@fr ;\n')
            # if present, at least one from each group of coordinates is required for it to make sense.
            if row.get("Required Coordinate", ""):
                output.writelines(
                    f'  rstypes:requireCoordinate "{sanitize(coordinate_name)}" ;\n'
                    for coordinate_name in row.get("Required Coordinate", "").split("+")
                )
            # scheme
            output.write("  skos:inScheme rstypes:recordSetTypes .\n")

    test_data = {
        "no_multi": [],
    }
    with open(temp_file, "w", encoding="utf-8") as output:
        # Copy the base turtle file
        with open(DIR / "data" / "base.ttl", "r", encoding="utf-8") as base:
            output.write(base.read())

        # Write out all the element names
        for row in read_lines_csv(DIR / "data" / "elements.csv", "Short Name"):
            output.write("\n")
            # Concept name
            short_name = row.get("Short Name", "")
            output.write(f"cnodc:{sanitize(short_name)} rdf:type skos:Concept ;\n")
            # Labels
            if row.get("English Label", ""):
                output.write(f'  skos:prefLabel "{row.get("English Label")}"@en ;\n')
            if row.get("French Label", ""):
                output.write(f'  skos:prefLabel "{row.get("French Label")}"@fr ;\n')
            # Documentation
            if row.get("English Description", ""):
                output.write(f'  skos:documentation "{row.get("English Description")}"@en ;\n')
            if row.get("French Description", ""):
                output.write(f'  skos:documentation "{row.get("French Description")}"@fr ;\n')
            # Element group
            eg = row.get("element Group", "")
            output.write(f'  cnodc:elementGroup "{map_group(eg)}" ;\n')
            test_name = map_group_for_tests(eg)
            if test_name not in test_data:
                test_data[test_name] = []
            test_data[test_name].append(short_name)
            # Type of data that can be stored in it
            output.write(f"  cnodc:dataType {map_data_type(row.get("Data Type", ""))} ;\n")
            # Preferred units (any unit that can be converted simply into these units is acceptable)
            if row.get("Preferred Units", ""):
                output.write(f'  cnodc:preferredUnit "{row.get("Preferred Units")}" ;\n')
            # CF standard name
            if row.get("Standard Name", ""):
                output.write(f'  cnodc:standardName "{row.get("Standard Name")}" ;\n')
            # CNODC bilingual variable name
            if row.get("Variable Name", ""):
                output.write(f'  cnodc:variableName "{row.get("Variable Name")}" ;\n')
            # IOOS category
            if row.get("IOOS Category", ""):
                output.write(f"  cnodc:ioosCategory ioos:{sanitize(row.get("IOOS Category"))} ; \n")
            # CIOOS EOVs
            if row.get("Essential Ocean Variable", ""):
                output.writelines(
                    f"  cnodc:essentialOceanVariable eov:{sanitize(eov)} ; \n"
                    for eov in row.get("Essential Ocean Variable", "").split(";")
                )
            # Minimum valid value
            if row.get("Minimum Value", ""):
                output.write(f"  cnodc:minValue {row.get("Minimum Value")} ; \n")
            # Maximum valid value
            if row.get("Maximum Value", ""):
                output.write(f"  cnodc:maxValue {row.get("Maximum Value")} ; \n")
            # Allowed values, separated by semicolons
            if row.get("Allowed Values", ""):
                output.writelines(
                    f'  cnodc:allowedValue "{allowed_value}" ;\n'
                    for allowed_value in row.get("Allowed Values", "").split(";")
                )
            # Whether to ignore this field when checking for duplicates.
            if row.get("Ignore For Duplicate Check", "N") == "Y":
                output.write('  cnodc:ignoreInDuplicateCheck "True" ;\n')
            # Whether to allow multiple values for this element.
            if row.get("Allow Multiple Values", "N") == "Y":
                output.write('  cnodc:allowMulti "True" ;\n')
            else:
                test_data["no_multi"].append(short_name)

            # Merge method
            if row.get("Merge Method", ""):
                output.write(f'  cnodc:mergeMethod "{row.get("Merge Method")}" ;\n')

            if row.get("Decoders", ""):
                for decoder in row.get("Decoders", "").split(";"):
                    if decoder != "*":
                        output.write(f'  cnodc:usedByDecoder "{decoder}" ;\n')

            # Mappings from the spreadsheet
            def _format_bufr_code(x: str) -> str:
                return "B" + str(x).rjust(5, "0")
            for column_name, vocabulary_name, match_type, formatter in (
                ("BUFR-Exact", "bufr4", "Exact", _format_bufr_code),
                ("BUFR-Narrower", "bufr4", "Narrower", _format_bufr_code),
                ("BUFR-Related", "bufr4", "Related", _format_bufr_code),
                ("PCODE", "pcode", "Exact", None),
                ("OceanGliders", "og1", "Exact", None),
            ):
                if match_list := row.get(column_name, ""):
                    if short_name not in maps:
                        maps[short_name] = {}
                    if vocabulary_name not in maps[short_name]:
                        maps[short_name][vocabulary_name] = []
                    maps[short_name][vocabulary_name].extend(
                        [(match_type, formatter(x) if formatter is not None else x) for x in match_list.split(";")]
                    )

            # Write out all the mappings.
            if row[0] in maps:
                for vocab_name in maps[row[0]]:
                    if vocab_name == "WMO Codes":
                        output.writelines(
                            f'  cnodc:wmoCodeGroup "{mapping[1]}" ; \n'
                            for mapping in maps[row[0]][vocab_name]
                        )
                    else:
                        prefix = map_vocab(vocab_name)
                        for mapping in maps[row[0]][vocab_name]:
                            if prefix == "bufr4":
                                actual_prefix = f"{prefix}{mapping[1][0:3]}"
                                code = mapping[1][3:]
                            else:
                                code = mapping[1]
                                actual_prefix = prefix
                            output.write(
                                f"  skos:{map_map_type(mapping[0])} {actual_prefix}:{sanitize(code)} ;\n"
                            )
            # The scheme
            output.write("  skos:inScheme cnodc:elements .\n")

    shutil.copy(temp_file, DIR / "cnodc.ttl")
    shutil.copy(temp_rs, DIR / "rstypes.ttl")
    shutil.copy(temp_eov, DIR / "eov.ttl")
    shutil.copy(temp_ioos, DIR / "ioos.ttl")
    with open(DIR.parent / "tests" / "test_data" / "ontology.json", "w") as output:
        output.write(json.dumps(test_data))
