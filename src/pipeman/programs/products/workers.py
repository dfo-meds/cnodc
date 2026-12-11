import datetime
import typing as t

from medsutil.ocproc2 import ParentRecord
from nodb.interface import NODBInstance
from nodb.observations import NODBObservationData
from nodb.products import ProductDefinition, ProductObservation
from pipeman.processing.payload_worker import NewObservationsWorkflowWorker
from pipeman.processing.payloads import NewObservationsPayload, ObservationPayload
from pipeman.processing.queue_worker import QueueItemResult


class ProductTriggerWorker(NewObservationsWorkflowWorker):
    def __init__(self, **kwargs):
        super().__init__(
            process_name="product_trigger", process_version="1.0", **kwargs
        )
        self.set_defaults(
            {
                "queue_name": "product_trigger",
                "next_queue": "workflow_continue",
                "error_queue": "product_trigger_errors",
            }
        )

    def process_payload(
        self, payload: NewObservationsPayload
    ) -> QueueItemResult | None:
        successes: list[tuple] = []
        failures: list[tuple] = []
        products: list[ProductDefinition] = [
            x for x in ProductDefinition.find_all(self.db)
        ]
        for obs_uuid, obs_date, crt in payload.stream_observation_info():
            obs_data = NODBObservationData.find_by_uuid(self.db, obs_uuid, obs_date)
            if obs_data is None:
                failures.append((obs_uuid, obs_date, crt.value))
                continue
            success = True
            for product in products:
                rule = None
                try:
                    rule = product.product_rule
                    use_obs = rule and rule.check(
                        obs_data, t.cast(ParentRecord, obs_data.record), crt
                    )
                except Exception as e:
                    e.add_note(f"Product: {product}")
                    if rule is not None:
                        e.add_note(f"Rule: {rule}")
                    self._log.exception("Exception in checking the product rule")
                    use_obs = False
                    success = False
                if use_obs:
                    try:
                        actions = product.product_actions
                    except Exception as e:
                        e.add_note(f"Product: {product}")
                        self._log.exception("Exception in loading product actions")
                        actions = []
                        success = False
                    for action in actions:
                        try:
                            action.act(self.db, obs_data, payload, self._halt_flag)
                        except Exception as e:
                            e.add_note(f"Product: {product}")
                            e.add_note(f"Action: {action}")
                            self._log.exception("Exception in executing product action")
                            success = False
            if success:
                successes.append((obs_uuid, obs_date, crt.value))
            else:
                failures.append((obs_uuid, obs_date, crt.value))
        if failures:
            self.prevent_default_progression()
            payload1 = NewObservationsPayload(observations=failures)
            payload1.enqueue(
                self.db, self.get_config("error_queue", "product_trigger_errors")
            )
            payload2 = NewObservationsPayload(observations=successes)
            payload2.enqueue(
                self.db, self.get_config("next_queue", "workflow_continue")
            )
