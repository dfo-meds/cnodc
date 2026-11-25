"""

"""
from azure.storage.queue import QueueClient, QueueMessage

from medsutil.exceptions import CodedError, HaltInterrupt
from medsutil.storage.azure_queues import AzureQueueHandle
from medsutil.storage.base_queue import StoredMessage
from pipeman.exceptions import CNODCError
from pipeman.processing.base_worker import BaseWorker
from pipeman.processing.queue_worker import QueueItemResult


class AzureQueueWorker(BaseWorker):
    """Execute a process on every queue item."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.set_defaults(
            {
                "azure_queue_url": None,
                "azure_hidden_time_seconds": 60,
                "delay_time_seconds": 5,
            }
        )
        self._message: StoredMessage | None = None

    def _run(self):
        vis_timeout = self.get_config("azure_hidden_time_seconds", 60, coerce=int)
        sleep_time = self.get_config("delay_time_seconds", 5, coerce=float)
        with AzureQueueHandle(self.get_config("azure_queue_url")) as queue_client:
            while self.continue_loop():
                msg = queue_client.get_message(vis_timeout)
                if msg:
                    self._process_next_message(msg)
                else:
                    self.responsive_sleep(sleep_time)

    def _process_next_message(self, message: StoredMessage):
        try:
            self.before_cycle()
            self.set_cycle_config({})
            self._message = message
            self._process_result(
                message, self.process_message(message.content)
            )
        except CodedError as ex:
            # Recoverable errors may be fixable later, so we requeue the item for retrying
            if ex.is_transient:
                self._process_result(message, QueueItemResult.RETRY, ex)

            # Non-recoverable mean the entire item should fail
            else:
                self._process_result(message, QueueItemResult.FAILED, ex)

        except Exception as ex:
            self._process_result(message, QueueItemResult.FAILED, ex)

        except (KeyboardInterrupt, HaltInterrupt) as ex:
            self._process_result(message, QueueItemResult.RETRY, ex)
            self._log.critical("HaltInterrupt detected")
            raise

        finally:
            self.after_cycle()
            self._message = None
            self._client = None

    def _process_result(self,
                        message: StoredMessage,
                        result: QueueItemResult | None,
                        exception: Exception | None = None):
        if result is None:
            result = QueueItemResult.SUCCESS
        self._log.trace(
            "Result of processing [%s] is [%s]",
            message.message_id,
            result
        )
        if exception is not None:
            self._log.exception("An exception occurred while processing [%s]: %s: %s",
                                message.message_id,
                                type(exception),
                                str(exception),
                                exc_info=(type(exception), exception, exception.__traceback__))
        if result is not QueueItemResult.RETRY:
            message.complete()

    def renew_item(self, timeout: int | None = None):
        if self._message is not None:
            self._log.trace("Renewing queue item [%s]", self._message.id)
            self._message.renew(timeout)

    def on_start(self):
        if not self.get_config("azure_queue_url"):
            raise CNODCError(
                "No queue url specified for an azure queue worker", "AZ-QUEUE-WORKER", 1000
            )
        super().on_start()

    def process_message(self, body: str) -> QueueItemResult | None:
        raise NotImplementedError
