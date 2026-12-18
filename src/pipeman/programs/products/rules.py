import zrlog

from medsutil import datadict as dd
from medsutil.exceptions import CodedError
from medsutil.halts import HaltFlag
from medsutil.ocproc2 import ParentRecord
from nodb.interface import NODBInstance
from nodb.observations import NODBObservationData, DataMode, NODBObservation, NODBWorkingRecord, NODBBatch
from nodb.products import ProductRule, ProductAction, ProductObservation
from pipeman.processing.payloads import Payload, ObservationPayload
from pipeman.processing.workflow import WorkflowController
from pipeman.programs.nodb.record_manager import CreationResultType, NODBRecordManager


class CreationResultTypeRule(ProductRule):
    restrict_types: set[CreationResultType] = dd.p_enum_set(
        CreationResultType, required=True
    )

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return res_type in self.restrict_types


class DataModeRule(ProductRule):
    data_mode: DataMode = dd.p_enum(DataMode, required=True)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return obs_data.data_mode is self.data_mode


class QualityCheckRule(ProductRule):
    quality_check: int = dd.p_int(default=0)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return (obs_data.quality_checks & self.quality_check) > 0


class ProfileParameterRule(ProductRule):
    parameter: str = dd.p_str(required=True)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        if "PROFILE" not in record.subrecords:
            return False
        for rs in record.subrecords.record_sets["PROFILE"].values():
            for rec in rs.records:
                if self.parameter in rec.parameters:
                    return True
        return False


class SurfaceParameterRule(ProductRule):
    parameter: str = dd.p_str(required=True)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return self.parameter in record.parameters


class OrRule(ProductRule):
    rules: list[ProductRule] = dd.p_object_list(ProductRule)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return any(x.check(obs_data, record, res_type) for x in self.rules)


class AndRule(ProductRule):
    rules: list[ProductRule] = dd.p_object_list(ProductRule)

    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        return all(x.check(obs_data, record, res_type) for x in self.rules)


class QueuePayloadAction(ProductAction):

    queue_name: str = dd.p_str()

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        new_payload = ObservationPayload(
            obs_uuid=obs_data.obs_uuid,
            received_date=obs_data.received_date,
        )
        if payload:
            new_payload.copy_details_from(payload, False)
        new_payload.enqueue(db, self.queue_name)


class CreateProductObservationAction(ProductAction):

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        existing = ProductObservation.find_by_uuid(db, self.product_name, obs_data.obs_uuid, obs_data.received_date)
        if existing is None:
            prod_obs = ProductObservation(
                product_name=self.product_name,
                obs_uuid=obs_data.obs_uuid,
                received_date=obs_data.received_date,
                processed=0
            )
            db.insert_object(prod_obs)


class StartWorkflowError(CodedError):
    CODE_SPACE = "START-WORKFLOW"


class StartWorkflowAction(ProductAction):

    workflow_name: str = dd.p_str()
    start_on_data_mode: DataMode | None = dd.p_enum(DataMode)
    required_missing_quality_check: int | None = dd.p_int()
    output_data_mode: DataMode = dd.p_enum(DataMode, required=True)
    quality_check_flag: int = dd.p_int(required=True)
    start_from_best: bool = dd.p_bool(default=True)

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        logger = zrlog.get_logger("nodb.products.start_workflow_action")
        controller = WorkflowController.load_controller(db, self.workflow_name, halt_flag)
        with NODBRecordManager(db) as rm:
            best_obs_data = obs_data
            if self.start_from_best:
                best_options = list(NODBObservation.find_all_better(
                    db,
                    obs_data.obs_uuid,
                    obs_data.received_date,
                    restrict_data_mode=self.start_on_data_mode,
                    require_no_quality_flag=self.required_missing_quality_check,
                ))
                if best_options:
                    if len(best_options) > 1:
                        # TODO: should we handle this case? there's more than one better?
                        logger.warning("Multiple options found for %s %s: [%s], we didn't pick one", obs_data.obs_uuid, obs_data.received_date, best_options)
                    elif best_options[0][0] != best_obs_data.obs_uuid or best_options[0][1] != best_obs_data.received_date:
                        od = NODBObservationData.find_by_uuid(
                            db,
                            best_options[0][0],
                            best_options[0][1]
                        )
                        if od is not None:
                            best_obs_data = od
                        else:
                            raise StartWorkflowError(f"We selected a better record that doesn't exist: {best_options[0]}")
                working_uuid = rm.create_working_entry(
                    best_obs_data.record,
                    best_obs_data.source_file_uuid,
                    best_obs_data.received_date,
                    best_obs_data.message_idx,
                    best_obs_data.record_idx,
                    data_mode=self.output_data_mode,
                    quality_flags=best_obs_data.quality_checks | self.quality_check_flag
                )
                if working_uuid is not None:
                    record = NODBWorkingRecord.find_by_uuid(db, working_uuid)
                    if record and record.qc_batch_id is None:
                        batch = NODBBatch()
                        db.insert_object(batch)
                        record.qc_batch_id = batch.batch_uuid
                        db.update_object(record)
                        controller.handle_incoming_batch(batch.batch_uuid, {}, db)
                    elif record:
                        logger.warning("Record %s was already assigned to a batch", working_uuid)
                    else:
                        raise StartWorkflowError(f"Record {working_uuid} was reported as created but wasn't")
