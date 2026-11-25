"""Support for Azure Queues

Note: this is not a plugin for the normal storage sub-system, but it
relies on the same configuration items as Files and Blobs so it made
sense to put it here.


There are three methods of providing Azure credentials to authenticate:

#1: Provide them in the Zirconium configuration file:

```
[azure.storage.STORAGE_ACCOUNT_NAME]
connection_string = "..."
```


#2: Provide your credentials in a method supported by DefaultAzureCredentials

#3: Include the SAS token in the URL (not recommended)

"""
from azure.core.exceptions import ResourceNotFoundError, ResourceExistsError
from azure.storage.queue import QueueClient, QueueMessage
import zirconium as zr
from autoinject import injector, auto

from medsutil.awaretime import AwareDateTime
from medsutil.storage.base_queue import StoredMessage, StorageQueueHandle


class AzureQueueMessage(StoredMessage):

    def __init__(self, client: QueueClient, message: QueueMessage):
        self._client = client
        self._message = message

    @property
    def content(self) -> str:
        return self._message.content

    @property
    def lock_expires(self) -> AwareDateTime | None:
        if self._message.expires_on is not None:
            return AwareDateTime.from_datetime(self._message.expires_on)
        return None

    @property
    def message_id(self) -> str:
        return f"{self._client.queue_name}:{self._message.id}"

    def renew(self, lock_time: int | None = None) -> bool:
        self._client.update_message(self._message, visibility_timeout=lock_time)
        return True

    def complete(self) -> bool:
        self._client.delete_message(self._message)
        return True

    def release(self) -> bool:
        return self.renew(0)


class AzureQueueHandle(StorageQueueHandle):

    config: zr.ApplicationConfig = auto()

    @injector.construct
    def __init__(self, url: str):
        from urllib.parse import urlparse
        pieces = urlparse(url)
        self._account_name = (pieces.hostname or "").split(".")[0]
        self._queue_name = pieces.path.strip("/")
        self._client: QueueClient | None = None
        self._enter_count: int = 0

    def __enter__(self):
        if self._client is None:
            self._client = self._new_client()
        self._enter_count += 1
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._enter_count -= 1
        if self._enter_count == 0 and self._client is not None:
            self._client.close()
            self._client = None

    def create(self, exists_ok: bool = True):
        try:
            self.client().create_queue()
        except ResourceExistsError:
            if not exists_ok:
                raise

    def delete(self):
        try:
            self.client().delete_queue()
        except ResourceNotFoundError:
            pass

    def exists(self) -> bool:
        try:
            _ = self.client().get_queue_properties()
            return True
        except ResourceNotFoundError:
            return False

    def send_message(self,
                     content: str,
                     lock_time: int | None = None,
                     ttl: int | None = None):
        client = self.client()
        client.send_message(content=content, visibility_timeout=lock_time, time_to_live=ttl if ttl is not None and ttl > 0 else -1)

    def get_message(self, lock_time: int | None = None) -> StoredMessage | None:
        client = self.client()
        message = client.receive_message(visibility_timeout=lock_time)
        if message:
            return AzureQueueMessage(client, message)
        else:
            return None

    def client(self) -> QueueClient:
        if self._client is not None:
            return self._client
        return self._new_client()

    def _new_client(self) -> QueueClient:
        return QueueClient.from_connection_string(
            self._get_connection_string(),
            self._queue_name
        )

    def _get_connection_string(self) -> str:
        return self.config.as_str(("storage", "azure", self._account_name, "connection_string"), default="")

    @staticmethod
    def supports(queue_url: str):
        if not queue_url.startswith(("http://", "https://")):
            return False
        from urllib.parse import urlparse
        pieces = urlparse(queue_url)
        return pieces.hostname is not None and pieces.hostname.endswith(".queue.core.windows.net")

