WIS Deduplication Worker
========================

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.wis.dedupe.WISMessageDeduplicationWorker
Input   :py:class:`pipeman.processing.payloads.FilePayload`
Output  :py:class:`pipeman.processing.payloads.SourceFilePayload`
======= ==================================================================================================================

This worker takes the incoming messages (that have been separated by the `../wis_prepass`) and checks for duplicates.

Duplicate checks have identical content. This is handled by:

1. Hashing the content and then checking if a message exists in the table with that hash. If not, there is no duplicate.
2. If there is, download the file(s) and compare the binary content directly (to ensure this isn't a hash collision).

Non-duplicate messages are added to the WIS incoming messages table, have a source file row created for them, and are passed on.

Duplicate messages update the ``times_seen`` and ``last_seen`` fields in the database and are not passed on to the next step.

Configuration
-------------

See Also
````````

* :confval:`QueueWorker#queue_name` (defaults to ``wis_intake``)
* :confval:`QueueWorker#next_queue` (defaults to ``workflow_continue``)
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
