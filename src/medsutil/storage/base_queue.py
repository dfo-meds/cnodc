import typing as t

from medsutil.awaretime import AwareDateTime


class StoredMessage:

    @property
    def content(self) -> str:
        raise NotImplementedError

    def __repr__(self) -> str:
        return self.message_id

    def __str__(self) -> str:
        return self.message_id

    @property
    def message_id(self) -> str:
        raise NotImplementedError

    @property
    def lock_expires(self) -> AwareDateTime | None:
        raise NotImplementedError

    def renew(self, lock_time: int | None = None) -> bool:
        raise NotImplementedError

    def complete(self) -> bool:
        raise NotImplementedError

    def release(self) -> bool:
        raise NotImplementedError


class StorageQueueHandle:

    def __enter__(self) -> t.Self:
        ...

    def __exit__(self, exc_type, exc_val, exc_tb):
        ...

    def send_message(self, message: StoredMessage, lock_time: int | None = None, ttl: int | None = None) -> bool:
        raise NotImplementedError

    def get_message(self, lock_time: int | None = None) -> StoredMessage | None:
        raise NotImplementedError

    def create(self, exists_ok: bool = True):
        raise NotImplementedError

    def delete(self):
        raise NotImplementedError

    def exists(self) -> bool:
        raise NotImplementedError

