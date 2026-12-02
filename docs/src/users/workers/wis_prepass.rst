WIS Prepass Worker
==================

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.wis.prepass.WISPrepassWorker`
Input   :py:class:`pipeman.processing.payloads.FilePayload`
Output  :py:class:`pipeman.processing.payloads.FilePayload`
======= ==================================================================================================================

This worker pre-processes messages from the GTS or WIS 2.0.
It handles two features:

1. Messages that were bundled are split into individual files.
2. Messages are converted to WIS JSON (see `../wis/wisjson` and `../wis/incoming` for details).

This ensures the incoming files are in a consistent format and have all the metadata in the file itself.


Configuration
-------------

.. confval:: NODBDecodeLoadWorker#upload_directory
   :type: str

   A string recognized by ``../storage`` where to save the files.


See Also
````````

* :confval:`QueueWorker#queue_name` (defaults to ``wis_prepass``)
* :confval:`QueueWorker#next_queue` (defaults to ``workflow_continue``)
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
