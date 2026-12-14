from autoinject import injector, auto

from medsutil.storage import StorageController
from nodb import interface
from medsutil import json
from medsutil.exceptions import CodedError
from nodb.interface import ScannedFileStatus
from pipeman.processing.azure_worker import AzureQueueWorker
from pipeman.processing.payloads import NewFilePayload


class AzureQueueIntakeError(CodedError):
    CODE_SPACE = "AZ-QUEUE-INTAKE"


class AzureQueueIntakeWorker(AzureQueueWorker):

    nodb: interface.NODB = auto()
    storage: StorageController = auto()

    @injector.construct
    def __init__(self, **kwargs):
        super().__init__(
            process_name="azure_queue_intake",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults({
            "download_queue": "file_download",
        })

    def process_message(self, body: str):
        try:
            content = json.load_dict(body)
        except json.JSONDecodeError as ex:
            raise AzureQueueIntakeError("Invalid JSON payload", 1002) from ex
        path = str(content.get("path", ""))
        if not path:
            raise AzureQueueIntakeError("Missing path", 1000)
        workflow = str(content.get("workflow", ""))
        if not workflow:
            raise AzureQueueIntakeError("Missing workflow", 1001)
        with self.nodb as db:
            status = db.scanned_file_status(path)
            if status is ScannedFileStatus.NOT_PRESENT:
                self._log.info("Found new file [%s]", path)
                db.note_scanned_file(path, None)
                payload = NewFilePayload(
                    file_path=path,
                    filename=content.get("filename", None),
                    modified_time=content.get("last-modified-time", None),
                    workflow_name=workflow
                )
                payload.metadata.update({
                    k: v
                    for k, v in content.items()
                    if k not in ("path", "workflow",)
                })
                payload.enqueue(db, self.get_config("download_queue", "file_download"))
                db.commit()
            else:
                self._log.info("Skipping old file [%s]", path)
