NODB Merge Worker
=================

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.dedupe.merger.NODBDuplicateMergeWorker`
Output  :py:class:`pipeman.processing.payloads.MergedFilePayload`
======= ==================================================================================================================

Expects a dictionary input with the following keys:

* current_uuid: The UUID of an item to merge
* current_date: The received date of the item to merge
* workflow_name: The workflow to start for the merged item
* others: A list of of two-tuples, which are the UUID and received dates of other items to include in the merge

The worker attempts to first perform an auto-merge of the observations provided.
The automerge will basically incorporate any non-conflicting data from the records.
For example, if one has ``Property1`` and the other has ``Property2``, the merged result has both Property1 and Property2.

Merge results can conflict, which triggers a mandatory review of the result. The following cases trigger this:

* If the recordset mapping process was less than certain
* If there are more records in a record set than the original
* If there are any elements at the same position in the record which have two different non-``None`` values (we account for rounding errors here and this is not reviewable)
* If there are different numbers of elements at the same position
* If there is a datetime comparison and one of the datetimes did not specify its uncertainty

Once the result is merged, it is saved as a file in OCPROC2 format.
The file is then sent for review (to ``review_queue``), if necessary (either if the ``review_all`` flag is set ot there was a conflict).
During review, it is expected that the user will make any necessary adjustments so that the OCPROC2 record reflects the merged data.

Once reviewed, it is sent to ``finish_queue`` which is usually set to restart the original workflow on the new item.


Configuration
-------------

.. confval:: NODBDuplicateMergeWorker#review_queue
   :type: str
   :default: nodb_merge_review

   Where items that need review are sent.

.. confval:: NODBDuplicateMergeWorker#finish-queue
   :type: str
   :default: workflow_continue

   When the merge is complete, the file is sent to this queue.

.. confval:: NODBDuplicateMergeWorker#error_queue
   :type: str
   :default: nodb_merge_errors

   If an item errors, it is sent here for further action.

.. confval:: NODBDuplicateMergeWorker#merge_directory
   :type: str

   A :doc:`../storage` compatible path to a directory where merged files are saved.

.. confval:: NODBDuplicateMergeWorker#review_all
   :type: bool
   :default: False

   If true, every merged output is reviewed.


See Also
````````

* :confval:`QueueWorker#queue_name` (default ``nodb_merge``)
* :confval:`QueueWorker#next_queue`
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
