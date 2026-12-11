import datetime
import typing as t

import medsutil.datadict as dd
import nodb.base as s
from medsutil.halts import HaltFlag
from medsutil.ocproc2 import ParentRecord
from nodb.interface import NODBInstance
from nodb.observations import DataMode, NODBObservationData, NODBObservation, NODBBatch, NODBWorkingRecord
from pipeman.processing.payloads import ObservationPayload, Payload
from pipeman.processing.workflow import WorkflowController
from pipeman.programs.nodb.record_manager import CreationResultType, NODBRecordManager


class ProductRule(dd.DataDictObject):
    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        raise NotImplementedError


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


class ProductAction(dd.DataDictObject):

    product_name: str = dd.p_str()

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        raise NotImplementedError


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


class StartWorkflowAction(ProductAction):

    workflow_name: str = dd.p_str()
    output_data_mode: DataMode = dd.p_enum(DataMode)
    quality_check_flag: int = dd.p_int()
    start_from_best: bool = dd.p_bool(default=True)

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        controller = WorkflowController.load_controller(db, self.workflow_name, halt_flag)
        with NODBRecordManager(db) as rm:
            best_options = NODBObservation.find_best_copy(
                db, obs_data.obs_uuid, obs_data.received_date
            )
            best_obs_data = None
            for check_uuid, check_date in best_options:
                obs = NODBObservationData.find_by_uuid(
                    db,
                    check_uuid,
                    check_date,
                    limit_fields=[
                        "obs_uuid",
                        "received_date",
                        "data_mode",
                        "quality_checks",
                    ],
                )
                if best_obs_data is None:
                    best_obs_data = obs
                if (
                        obs is not None
                        and obs.data_mode is self.output_data_mode
                        and obs.quality_checks & self.quality_check_flag
                ):
                    break
                if self.start_from_best and best_obs_data is not None:
                    obs_data = best_obs_data
                working_uuid = rm.create_working_entry(
                    obs_data.record,
                    obs_data.source_file_uuid,
                    obs_data.received_date,
                    obs_data.message_idx,
                    obs_data.record_idx,
                    data_mode=self.output_data_mode,
                    quality_flags=obs_data.quality_checks | self.quality_check_flag
                )
                if working_uuid is not None:
                    batch = NODBBatch()
                    db.insert_object(batch)
                    # TODO: we should not override existing batch IDs here?!!!
                    NODBWorkingRecord.bulk_set_batch_uuid(
                        db, batch_uuid=batch.batch_uuid, working_uuids=[working_uuid]
                    )
                    controller.handle_incoming_batch(batch.batch_uuid, {}, db)


class ProductDefinition(s.MetadataMixin, s.NODBBaseObject):
    TABLE_NAME = "nodb_product_definitions"

    product_name: str | None = s.StringColumn()
    _product_actions: list = s.JsonListColumn(managed_name="product_actions")
    _product_rule: dict = s.JsonDictColumn(managed_name="product_rule")

    def update_from_config(self, config: dict[str, t.Any]):
        if "product_rule" in config:
            rule = config.pop("product_rule")
            if rule:
                self.product_rule = ProductRule.import_from_map(rule)
            else:
                self.product_rule = None
        if "actions" in config:
            actions = config.pop("actions")
            if actions:
                self.product_actions = [ProductAction.import_from_map(a) for a in actions]
            else:
                self.product_actions = []
        self.metadata.update(config)

    @property
    def product_rule(self) -> ProductRule | None:
        if self._product_rule is None:
            return None
        return ProductRule.import_from_map(self._product_rule)

    @product_rule.setter
    def product_rule(self, value: ProductRule):
        self._product_rule = value.export()

    @property
    def product_actions(self) -> list[ProductAction]:
        if not self._product_actions:
            return []
        return [
            ProductAction.import_from_map(x) for x in self._product_actions
        ]

    @product_actions.setter
    def product_actions(self, value: list[ProductAction]):
        self._product_actions = [
            x.export() for x in value
        ]

    def add_product_action(self, action: ProductAction):
        if not self._product_actions:
            self._product_actions = []
        self._product_actions.append(action.export())

    def observations(
        self, db: NODBInstance, new_only: bool = True, **kwargs
    ) -> t.Iterable[ProductObservation]:
        yield from ProductObservation.find_by_product(
            db, self.product_name or "", new_only=new_only, **kwargs
        )

    @classmethod
    def find_by_name(
        cls, db: NODBInstance, product_name: str, **kwargs
    ) -> ProductDefinition | None:
        return db.load_object(cls, filters={"product_name": product_name}, **kwargs)


class ProductObservation(s.NODBBaseObject):
    TABLE_NAME = "nodb_product_observation"
    PRIMARY_KEYS = (
        "product_name",
        "obs_uuid",
        "received_date",
    )

    product_name: str = s.StringColumn()
    obs_uuid: str = s.StringColumn()
    received_date: datetime.date = s.DateColumn()
    processed: int = s.IntColumn(default=0)

    def load_observation_data(self, db: NODBInstance, **kwargs):
        from nodb.observations import NODBObservationData

        return NODBObservationData.find_by_uuid(
            db, self.obs_uuid, self.received_date, **kwargs
        )

    @classmethod
    def find_by_uuid(
        cls,
        db: NODBInstance,
        product_name: str,
        obs_uuid: str,
        received_date: str | datetime.date,
        **kwargs,
    ) -> ProductObservation | None:
        return db.load_object(
            cls,
            filters={
                "obs_uuid": obs_uuid,
                "received_date": received_date,
                "product_name": product_name,
            },
            **kwargs,
        )

    @classmethod
    def find_by_product(
        cls, db: NODBInstance, product_name: str, new_only: bool = True, **kwargs
    ) -> t.Iterable[ProductObservation]:
        filters: dict[str, str | int] = {"product_name": product_name}
        if new_only:
            filters["processed"] = 0
        yield from db.stream_objects(cls, filters=filters, **kwargs)
