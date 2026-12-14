import pathlib

from medsutil.awaretime import AwareDateTime
from medsutil.byteseq import ByteSequenceReader
from medsutil.exceptions import CodedError
from medsutil.storage import FilePath, StorageTier
from medsutil.wis import WISMessageParser, WISMessage
from pipeman.processing.payload_worker import FileWorkflowWorker
from pipeman.processing.payloads import FilePayload
from pipeman.processing.queue_worker import QueueItemResult


class WISPrepassWorker(FileWorkflowWorker):

    def __init__(self, **kwargs):
        super().__init__(
            process_name="wis_prepass",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults({
            "queue_name": "wis_prepass",
            "next_queue": "workflow_continue",
            "upload_directory": None,
            "storage_tier": "frequent",
            "metadata": {
                "StoragePlan": "HOT",
                "PublicationPlan": "NONE",
                "Program": "WIS",
                "Dataset": "BULLETINS",
                "CostUnit": "CNODC",
                "AccessLevel": "GENERAL",
                "SecurityLabel": "UNCLASSIFIED",
                "Compression": "NONE",
            }
        })

    def process_payload(self, payload: FilePayload) -> QueueItemResult | None:
        file = self.download_to_temp_file()
        self.split_into_messages(file, {
            x[4:]: y
            for x, y in payload.metadata.items()
            if x.startswith("wis-")
        })
        self.prevent_default_progression()

    def split_into_messages(self, file: pathlib.Path, headers: dict[str, str]):
        with open(file, "rb") as h, self.get_handle(self.get_config("upload_directory"), True) as handle:
            if not (handle.exists() and handle.is_dir()):
                raise CodedError("Storage directory does not exist or is not a directory", 1000, code_space="WIS-PREPASS")
            parser = WISMessageParser(ByteSequenceReader(self._halt_flag.read_all(h)), headers)
            for message in parser.split_messages():
                self._save_new_message(message, handle)

    def _save_new_message(self, message: WISMessage, directory: FilePath) -> None:
        basename = message.file_name()
        index = 0
        handle = directory.child(f"{basename}.wisj")
        while handle.exists():
            index += 1
            handle = directory.child(f"{basename}.{index}.wisj")
        temp_file = self.temp_dir() / handle.name
        with open(temp_file, "wb") as h:
            for b in message.encode():
                h.write(b)
        tier = self.get_config("storage_tier", None)
        if tier:
            tier = StorageTier(tier)
        handle.upload(temp_file, metadata=self.get_config("metadata", None), storage_tier=tier)
        next_payload = self.file_payload_from_path(handle.path(), AwareDateTime.utcnow())
        self.progress_payload(next_payload)
