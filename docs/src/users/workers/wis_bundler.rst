WIS Bundler
============

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.wis.bundler.WISMessageBundleWorker`
======= ==================================================================================================================

This scheduled task checks the WIS Incoming Messages table for entries that meet the following criteria:

1. The message is compatible with the GTS 1 format (i.e. it has a proper GTS header we can use).
2. The message has not yet been bundled.

It sorts these into BUFR and TAC messages (GRIB and other messages are not handled).

From these, it generates a file which has the following format::

    HEADER_1
    MESSAGE_BODY_1

    HEADER_2
    MESSAGE_BODY_2

    ...

    HEADER_N
    MESSAGE_BODY_N

If the maximum file size is set, the bundle is (mostly) guaranteed to be less than the given file size.
However, it is guaranteed to also contain at least one WIS message. The maximum file size is only exceeded
if the first message itself is larger than the maximum file size.

This file is then sent to a storage location with the name ``gts-YYYYmmdd_HHMMSS.[SUFFIX]``
where ``[SUFFIX]`` is ``.bufr`` for BUFR files and ``.ascii`` for ASCII files.

If the storage location supports it, files are first uploaded with the name ``.temp-gts``
and then renamed. Otherwise, it is directly uploaded. Incomplete files are deleted (unless its
the connection to the storage device that breaks).

When the message is uploaded, the database entries are updated to indicate that they have been bundled.
If there is an issue updating the database entries, the uploaded file is removed.
It would be ideal for those using the bundled files to ensure they have not been recently modified.

.. warning::

   GTS messages sent over the WIS 2.0 may not work correctly (as of 2026-12-02).
   It is unclear if the WIS 2.0 integration will pass the ``GGYYyy`` component of the GTS header as metadata.
   If it doesn't, we should use the received date and generate the GGYYyy component. But this isn't implemented yet.


.. important::

   WIS 2.0 messages not also sent to the GTS will NOT be bundled here as a GTS header cannot be built for them.


.. important::

   If there are issues with the database and the file storage device at the same time, messages may be duplicated.
   This is incredibly unlikely, but you should be aware of it. However, messages will never be missed.


Configuration
-------------

.. confval:: WISMessageBundleWorker#output_directory
   :type: str

   A string recognized by ``../storage`` where to save the bundled files.

.. confval:: WISMessageBundleWorker#maximum_file_size
   :type: int
   :default: 104857600 (100 MiB)

   The maximum file size to provide (but all files contain at least one message).


See Also
````````

* :confval:`ScheduledTask#schedule_mode`
* :confval:`ScheduledTask#delay_fuzz_milliseconds`
* :confval:`ScheduledTask#run_on_boot`
* :confval:`ScheduledTask#delay_seconds`
* :confval:`ScheduledTask#cron`
* :confval:`ScheduledTask#cron_job_hash`
* :confval:`BaseWorker#save_file`
* :confval:`BaseWorker#max_check_delay_seconds`
