NODB Decode Worker
==================

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.nodb.loader.NODBDecodeLoadWorker`
Input   :py:class:`pipeman.processing.payloads.FilePayload` or :py:class:`pipeman.processing.payloads.SourceFilePayload`
Output  :py:class:`pipeman.processing.payloads.SourceFilePayload`
======= ==================================================================================================================

Runs a decoder (see :doc:`../decoding`) on the file provided.
The decoder is expected to produce one or more :doc:`../ocproc2/index` records.
These are saved as working records in the database.

If there are errors during the decoding process, they are recorded.

Configuration
-------------

.. confval:: NODBDecodeLoadWorker#failure_queue
   :type: str
   :default: decode_failure

   If decoding fails, this queue is where the next items are sent.

.. confval:: NODBDecodeLoadWorker#error_directory
   :type: str

   If decoding fails for a specific message in a multi-message file, the message that
   failed is uploaded here.

   Only required if multi-message files are processed.

.. confval:: NODBDecodeLoadWorker#decoder_class
   :type: str

   A fully-qualified name of a Python class which can be used for decoding.

.. confval:: NODBDecodeLoadWorker#decode_kwargs
   :type: dict[str, any]
   :default: {}

   Keyword arguments to pass to the Python class constructor.

.. confval:: NODBDecodeLoadWorker#allow_reprocessing
   :type: bool
   :default: False

   If true, files can be reprocessed and any new records created.

.. confval:: NODBDecodeLoadWorker#autocomplete_records
   :type: bool
   :default: False

   If true, records are inserted as new observations instead of working records.

.. confval:: NODBDecodeLoadWorker#default_data_mode
   :type: str
   :default: ??

   The default data mode if not specified (should be ``RT`` or ``DM``).

.. confval:: NODBDecodeLoadWorker#default_quality_flags
   :type: int
   :default: 0

   The default quality flags to apply to the record

See Also
````````

* :confval:`QueueWorker#queue_name`
* :confval:`QueueWorker#next_queue`
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
