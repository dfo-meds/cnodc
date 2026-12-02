import datetime
import typing as t
from typing import Awaitable

import nodb.base as s
from gcapp.queries import Equals, Like, SqlCondition, And, BitAnd
from medsutil.awaretime import AwareDateTime
from nodb import interface


class WISIncomingMessage(s.NODBBaseObject):
    message_uuid: str = s.UUIDColumn()
    wis_versions: int = s.IntColumn(default=0)
    message_id: str = s.StringColumn()
    path: str = s.StringColumn()
    hash: str = s.StringColumn()
    received_date: datetime.date = s.DateColumn()
    bundled: int = s.IntColumn(default=0)
    source_file_uuid: str = s.UUIDColumn()
    message_type: str = s.StringColumn()
    times_seen: int = s.IntColumn(default=0)
    last_seen: AwareDateTime = s.DateTimeColumn()

    @classmethod
    def find_by_uuid(
        cls, db: interface.NODBInstance, message_uuid: str, **kwargs
    ) -> WISIncomingMessage | None:
        return db.load_object(
            cls,
            filters={
                "message_uuid": message_uuid,
            },
            **kwargs,
        )

    @classmethod
    def find_by_hash(
        cls, db: interface.NODBInstance, message_hash: str, **kwargs
    ) -> t.Iterable[WISIncomingMessage]:
        yield from db.stream_objects(
            cls,
            filters={
                "hash": message_hash,
            },
            **kwargs,
        )

    @classmethod
    def find_unbundled(cls,
                       db: interface.NODBInstance,
                       message_type: str,
                       supported_versions: int | None = None,
                       **kwargs) -> t.Iterable[WISIncomingMessage]:
        conditions: list[SqlCondition] = [Equals("bundled", 0)]
        if supported_versions:
            conditions.append(BitAnd("wis_versions", supported_versions))
        if "%" in message_type:
            conditions.append(Like("message_type", message_type))
        else:
            conditions.append(Equals("message_type", message_type))
        yield from db.stream_objects(
            cls,
            filters=And(conditions),
            **kwargs,
        )
