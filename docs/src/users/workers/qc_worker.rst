QC Worker
=========

======= ==================================================================================================================
Source  :py:class:`pipeman.programs.qc.qcworker.NODBQCWorker
Input   :py:class:`pipeman.processing.payloads.BatchPayload` or :py:class:`pipeman.processing.payloads.SourceFilePayload`
Output  :py:class:`pipeman.processing.payloads.BatchPayload`
======= ==================================================================================================================

This worker runs one or more `../qc_tests/index` on the incoming records.

The business logic is handled by :py:class:`pipeman.programs.qc.runner.QCTestRunner`, the worker
essentially builds a test runner and starts it working.

The QC test runner processes records one-by-one using the following logic:

1. If there is a temporary outcome already for this test (which happens if the worker restarts part way through), it skips it.
2. Every test is run on the record in order
3. If any test might change the platform identifier, the results are batched by outcome and platform ID. Otherwise, they're just batched by outcome.
4. If any test indicated that manual review is needed, the record is sent for manual review
5. If an error is raised during a test, the record is sent to the failure queue
6. Otherwise, it is sent to the next queue.

See `../qc_tests/index` for more details on how QC works.


Configuration
-------------

.. confval:: NODBQCWorker#qc_tests
   :type: list[dict | str]

   Contains a list of dictionaries or strings that define QC tests to run.
   If a dictionary is provided, it must contain a ``class_name`` entry with the
   fully-qualified Python path to the QC test class to run.
   It may also contain the ``kwargs`` entry which is a dictionary of keyword arguments
   to provide to the class constructor.
   If a string is provided, it must be the fully-qualified Python path to the QC test class to run
   and no constructor arguments will be used.

.. confval:: NODBQCWorker#review_test_protocol
   :type: str
   :default: nodb

   A test protocol that manual review actions will be categorized under.

.. confval:: NODBQCWorker#review_queue
   :type: str
   :default: nodb_manual_review

   The queue where items that require manual review are sent.

.. confval:: NODBQCWorker#error_queue
   :type: str
   :default: nodb_qc_errors

   The queue where items that raise errors are sent.

.. confval:: NODBQCWorker#recheck_queue
   :type: str
   :default: (whatever the current queue name is)

   If the user wants the items to be rechecked, they will be sent to this queue.




See Also
````````

* :confval:`QueueWorker#queue_name`
* :confval:`QueueWorker#next_queue` (defaults to ``workflow_continue``)
* :confval:`QueueWorker#delay_time_seconds`
* :confval:`QueueWorker#delay_factor`
* :confval:`QueueWorker#max_delay_time_seconds`
* :confval:`QueueWorker#retry_delay_seconds`
* :confval:`QueueWorker#deprioritize_failures`
* :confval:`QueueWorker#allow_queue_item_config`
