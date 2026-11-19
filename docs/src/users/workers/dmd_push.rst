DMD Push Worker
===============

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.dmd.pusher.DMDMetadataPushWorker`
======= ==================================================================================================================

Expects a dictionary which is entirely metadata for the metadata dashboard.
This dictionary is built by using :py:class:`pipeman.programs.dmd.metadata.DatasetMetadata` object,
then calling its ``to_map()`` method.

The worker just calls :py:meth:`pipeman.programs.dmd.dmd.DataManagerController.upsert_dataset` with the
given dictionary.


Configuration
-------------

See Also
````````

* :confval:`QueueWorker#queue_name` (default ``dmd_metadata_push``)
* :confval:`QueueWorker#next_queue`
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
