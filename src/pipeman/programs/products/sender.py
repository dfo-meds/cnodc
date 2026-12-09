from medsutil.exceptions import CodedError
from medsutil.storage import FilePath
from medsutil.storage.interface import FeatureFlag
from nodb.queue import NODBQueueItem
from pipeman.processing.payload_worker import PayloadWorker
from pipeman.processing.payloads import FileUploadPayload, Payload
from pipeman.processing.queue_worker import QueueWorker


class FileUploadWorker(PayloadWorker):

    def __init__(self, **kwargs):
        super().__init__(
            require_type=FileUploadPayload,
            process_name="file_sender",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults({
            "allow_overwrite": "always",
            "allow_remove_original": True,
            "queue_name": "file_upload",
        })

    def process_payload(self, item: FileUploadPayload):
        with self.get_handle(item.source, True) as src:
            with self.get_handle(item.destination_directory, True) as dst:
                if item.destination_name:
                    dst = dst.subfile(item.destination_name)
                ao_str = self.get_config("allow_overwrite", "always")
                if ao_str == "always":
                    ao = True
                elif ao_str == "never":
                    ao = False
                else:
                    ao = item.allow_overwrite
                self._move_file(src, dst, ao, item.metadata)
            if item.remove_after_send and self.get_config("allow_remove_original", True):
                src.remove()

    def _move_file(self, src: FilePath, dst: FilePath, allow_overwrite: bool = False, metadata: dict[str, str] | None = None):
            if allow_overwrite and dst.exists():
                raise CodedError("File already exists", 1002, code_space="FILE-UPLOAD")
            if dst.supports_feature(FeatureFlag.FAST_MOVE):
                temp = dst.parent.subfile("." + dst.name + ".tmp")
                src.copy(temp)
                temp.move(dst, allow_overwrite=allow_overwrite)
            else:
                src.copy(dst, allow_overwrite=allow_overwrite)
            if metadata and dst.supports_feature(FeatureFlag.METADATA):
                dst.set_metadata(metadata)
