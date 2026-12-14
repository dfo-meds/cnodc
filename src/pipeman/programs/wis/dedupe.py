import hashlib
import pathlib

from medsutil.awaretime import AwareDateTime
from medsutil.byteseq import ByteSequenceReader
from medsutil.exceptions import CodedError
from medsutil.wis import WISMessageParser, WISMessage
from nodb.wis import WISIncomingMessage
from pipeman.processing.payload_worker import FileWorkflowWorker
from pipeman.processing.payloads import FilePayload
from pipeman.processing.queue_worker import QueueItemResult
from pipeman.programs.nodb.record_manager import NODBRecordManager


class WISMessageDeduplicationWorker(FileWorkflowWorker):

    def __init__(self, **kwargs):
        super().__init__(
            process_name="wis_deduplicator",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults({
            "queue_name": "wis_intake",
            "next_queue": "workflow_continue",
        })

    def process_payload(self, payload: FilePayload) -> QueueItemResult | None:
        file = self.download_to_temp_file()
        self.check_for_duplicates(file, payload)
        self.prevent_default_progression()

    def check_for_duplicates(self, file: pathlib.Path, payload: FilePayload):
        message = self.get_header_and_content(file, {
            x[4:]: y
            for x, y in payload.metadata.items()
            if x.startswith("wis-")
        })
        content_hash = hashlib.sha256(message.content, usedforsecurity=False).hexdigest()
        dupe_message = self.is_duplicate(message, content_hash)
        if not dupe_message:
            self._create_source_file(payload, message, content_hash)
        else:
            dupe_message.times_seen += 1
            dupe_message.last_seen = AwareDateTime.utcnow()
            self.db.update_object(dupe_message)
            self.db.commit()


    def get_header_and_content(self, file: pathlib.Path, headers: dict[str, str]) -> WISMessage:
        with open(file, "rb") as h:
            parser = WISMessageParser(ByteSequenceReader(self._halt_flag.read_all(h)), headers)
            message_iter = iter(parser.split_messages())
            first = None
            second = None
            try:
                first = next(message_iter)
                second = next(message_iter)
            except StopIteration:
                pass
            if second is not None:
                raise CodedError("Messages must be separated first", 1000, code_space="WIS-DEDUPE")
            if first is None:
                raise CodedError("No WIS messages present", 1001, code_space="WIS-DEDUPE")
            return first


    def is_duplicate(self, message: WISMessage, content_hash: str) -> WISIncomingMessage | None:
        comparables = [
            x for x in WISIncomingMessage.find_by_hash(self.db, content_hash)
        ]
        for idx, comparable in enumerate(comparables):
            with self.get_handle(comparable.path, True) as handle:
                local = self.temp_dir() / f"temp.{idx}"
                handle.download(local)
                _, other_content = self.get_header_and_content(local, {})
                if other_content == message.content:
                    return comparable
        return None

    def _create_source_file(self, payload: FilePayload, message: WISMessage, content_hash: str):
        source_file = NODBRecordManager.ensure_source_file(
            self.db,
            payload.file_path,
            payload.filename,
            payload.get_metadata("source-name", ""),
            payload.get_metadata("program-name", ""),
            payload.get_metadata("source-file-identifier", ""),
            last_modified_date=payload.last_modified_date
        )
        wis = WISIncomingMessage(
            wis_versions=message.supported_versions,
            message_id=message.message_id,
            path=payload.file_path,
            hash=content_hash,
            received_date=message.received_date,
            bundled=0,
            source_file_uuid=source_file.source_uuid,
            message_type=message.message_long_type,
            times_seen=1,
            last_seen=AwareDateTime.utcnow(),
        )
        self.db.insert_object(wis)
        next_payload = self.source_payload_from_nodb(source_file)
        self.progress_payload(next_payload, prevent_default_progression=True)
        self.db.commit()
