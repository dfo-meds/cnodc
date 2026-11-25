import json
from unittest import SkipTest

from autoinject import injector
from azure.core.exceptions import ResourceExistsError
from zirconium import ApplicationConfig

from medsutil.storage.azure_queues import AzureQueueHandle
from tests.helpers.base_test_case import BaseTestCase, skip_long_test


@skip_long_test
class TestLiveAzureQueues(BaseTestCase):

    @classmethod
    @injector.inject
    def setUpClass(cls, config: ApplicationConfig = None):
        cls._account_name = config.as_str(("tests", "azure_storage", "account_name"))
        connection_str = config.as_str(("tests", "azure_storage", "connection_string"))
        if not (cls._account_name and connection_str):
            raise SkipTest("no azure queue for tests has been configured")
        cls._queue_name = "mytestqueue"

        try:
            from azure.storage.queue import QueueServiceClient
            qsc = QueueServiceClient.from_connection_string(connection_str)
            q = qsc.get_queue_client(cls._queue_name)
            try:
                q.create_queue()
            except ResourceExistsError:
                q.clear_messages()
        except Exception as ex:
            raise SkipTest(f"issues creating a queue: {str(ex)}")

    def test_connection(self):
        wrapper = AzureQueueHandle(
            f"https://{self._account_name}.queue.core.windows.net/{self._queue_name}"
        )
        with wrapper.client() as qc:
            try:
                qc.send_message(json.dumps({"foo": "bar"}))
                messages = qc.receive_messages()
                for batch in messages.by_page():
                    for message in batch:
                        self.assertEqual(json.loads(message.content), {"foo": "bar"})
            finally:
                qc.clear_messages()
