CNODC BUFR Section 2
====================

To facilitate matching incoming GTS records with those we already have, we will be adding data to section 2 of the BUFR format.
This will contain the original data mode and observation ID (if present) of each observation in the file.

Format
------
The format is expected to be as follows:

* Starts with ``CNODC`` to indicate that this is our header.
* Followed by integers (the version number) and then a new-line character.
* The remaining is then in CSV format, with one row for each observation in the BUFR file.
* The rows for version 1 contain the data mode (``RT`` or ``DM``) in the first column and the observation in the second.
* Note that observation IDs may not contain the new line character.
