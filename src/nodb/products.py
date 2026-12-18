import datetime
import typing as t

import medsutil.datadict as dd
import nodb.base as s
from medsutil.halts import HaltFlag
from medsutil.ocproc2 import ParentRecord
from nodb.interface import NODBInstance
from nodb.observations import NODBObservationData
from pipeman.processing.payloads import Payload
from pipeman.programs.nodb.record_manager import CreationResultType


class ProductRule(dd.DataDictObject):
    def check(
        self,
        obs_data: NODBObservationData,
        record: ParentRecord,
        res_type: CreationResultType,
    ) -> bool:
        raise NotImplementedError


class ProductAction(dd.DataDictObject):

    product_name: str = dd.p_str()

    def act(self,
            db: NODBInstance,
            obs_data: NODBObservationData,
            payload: Payload | None = None,
            halt_flag: HaltFlag | None = None):
        raise NotImplementedError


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
