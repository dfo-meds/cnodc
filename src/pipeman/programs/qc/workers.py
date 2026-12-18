import typing as t

from medsutil.awaretime import AwareDateTime
from medsutil.dynamic import dynamic_object
from medsutil.exceptions import CodedError
from medsutil.ocproc2 import OCProc2Action, QCTestRunInfo, QCResult
from nodb.interface import NODBInstance
from pipeman.processing.payload_worker import WorkflowWorker
from pipeman.processing.payloads import BatchPayload, SourceFilePayload, WorkflowPayload, Payload, WorkingRecordPayload, \
    stream_payload_working_records
from pipeman.processing.queue_worker import QueueItemResult
from pipeman.programs.qc.runner import QCTestRunner, ResultBatcher


class NODBQCWorker(WorkflowWorker):
    def __init__(self, **kwargs):
        super().__init__(process_name="qc_worker", process_version="1.0", **kwargs)
        self.set_defaults(
            {
                "qc_tests": [],
                "next_queue": "workflow_continue",
                "review_queue": "nodb_manual_review",
                "review_test_protocol": None,
                "error_queue": "nodb_qc_errors",
                "recheck_queue": None,
            }
        )

    def _build_test_runner(self):
        return QCTestRunner(
            self.db,
            self.process_full_id,
            self._queue_new_batch,
            [
                (
                    dynamic_object(x.get("class_name", "")),
                    x.get("args", None),
                    x.get("kwargs", None),
                )
                if isinstance(x, dict)
                else (dynamic_object(x), None, None)
                for x in self.get_config("qc_tests")
            ],
        )

    def _queue_new_batch(self, db: NODBInstance, new_batch_uuid: str, outcome: int):
        bp = self.batch_payload_from_uuid(new_batch_uuid)
        bp.metadata["recheck-queue"] = None
        bp.metadata["next-queue"] = None
        bp.metadata["error-queue"] = None
        if outcome == ResultBatcher.RESULT_NEXT:
            bp.enqueue(db, self.get_config("next_queue"))
        elif outcome == ResultBatcher.RESULT_REVIEW:
            bp.metadata["review-protocol"] = self.get_config(
                "review_test_protocol", "nodb"
            )
            bp.metadata["recheck-queue"] = self.get_config(
                "recheck_queue", self.get_config("queue_name", None)
            )
            bp.metadata["next-queue"] = self.get_config("next_queue", None)
            bp.metadata["error-queue"] = self.get_config("error_queue", None)
            bp.enqueue(db, self.get_config("review_queue"))
        else:
            bp.enqueue(db, self.get_config("error_queue"))

    def process_payload(self, payload: WorkflowPayload) -> QueueItemResult | None:
        if isinstance(payload, BatchPayload):
            batch = payload.load_batch(self.db)
            runner = self._build_test_runner()
            runner.qc_batch(batch)
            self._current_item.mark_complete(self.db)
            self.db.commit()
            self.prevent_default_progression()
            return QueueItemResult.HANDLED
        elif isinstance(payload, SourceFilePayload):
            source = payload.load_source_file(self.db)
            runner = self._build_test_runner()
            runner.qc_source_file(source)
            self._current_item.mark_complete(self.db)
            self.db.commit()
            self.prevent_default_progression()
            return QueueItemResult.HANDLED
        else:
            raise CodedError(
                f"Invalid payload type for QC processing (must be batch or source file, found {payload.__class__.__name__})",
                1000,
                code_space="QC-WORKER",
            )


class QCForwardWorker(WorkflowWorker):
    def __init__(self, **kwargs):
        super().__init__(process_name="qc_forwarder", process_version="1.0", **kwargs)
        self.set_defaults({"queue_name": "qc_forward"})

    def process_payload(self, payload: Payload) -> QueueItemResult | None:
        if isinstance(payload, (SourceFilePayload, BatchPayload, WorkingRecordPayload)):
            for working_record in stream_payload_working_records(self.db, payload):
                actions = working_record.metadata.get("proposed_actions", None)
                if actions is None:
                    continue
                loaded_actions = [
                    OCProc2Action.import_from_map(t.cast(dict, action))
                    for action in t.cast(list, actions)
                ]
                record = working_record.record
                qc_result = QCTestRunInfo(
                    test_protocol=payload.metadata.get("review_protocol", "nodb"),
                    test_name="manual_review",
                    test_version="1.0",
                    test_date=AwareDateTime.now(),
                    result=QCResult.MANUAL_PASS,
                    test_tags=["GTSPP 5.1"],
                    applied_actions=loaded_actions,
                )
                record.qc_tests.append(qc_result)
                for action in loaded_actions:
                    action.apply(record)
                working_record.delete_metadata("proposed_actions")
                working_record.record = record
                self.db.update_object(working_record)
                self.db.commit()
        self.progress_payload(
            payload, next_queue=payload.followup_queue, prevent_default_progression=True
        )
