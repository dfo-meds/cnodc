QC Worker
=========

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.qc.qcforward.QCForwardWorker
Input   :py:class:`pipeman.processing.payloads.BatchPayload` or :py:class:`pipeman.processing.payloads.SourceFilePayload` or :py:class:`pipeman.processing.payloads.WorkingRecordPayload`
Output  as received
======= ==================================================================================================================

After manual review has been performed, queue items are routed to this worker.

This worker applies all the pending actions that were decided on during manual review.
It then progresses them to the next queue (as per what `qc_worker` set on them).


Configuration
-------------

See Also
````````

* :confval:`QueueWorker#queue_name` (defaults to ``qc_forward``)
* :confval:`QueueWorker#next_queue` (defaults to ``workflow_continue``)
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
