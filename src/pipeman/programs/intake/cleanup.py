import datetime
import pathlib
import tarfile

import zirconium as zr

from medsutil import awaretime
from medsutil.awaretime import AwareDateTime
from medsutil.storage import FilePath, StorageTier
from pipeman.processing.scheduled_task import ScheduledTask


class DirectoryArchiveTask(ScheduledTask):

    def __init__(self, **kwargs):
        super().__init__(
            process_name="directory_archiver",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults = {
            "directory": None,
            "archive_directory": None,
            "max_file_age_seconds": 3600 * 24 * 7 * 26,
            "max_bundle_count": 10000,
            "metadata": None,
            "storage_tier": str,
        }

    def execute(self):
        with self.get_handle(self.get_config("intake_directory", None), True) as directory:
            max_count = self.get_config("max_bundle_count", 10000)
            max_age = AwareDateTime.utcnow() - datetime.timedelta(self.get_config("max_file_age_seconds", 3600 * 24 * 7 * 26))
            metadata = self.get_config("metadata", {}) or {}
            storage_tier = self.get_config("storage_tier", None)
            if storage_tier is not None:
                storage_tier = StorageTier(storage_tier)
            work = [directory]
            remove_list: list[FilePath] = []
            first = True
            while work:
                current_dir = work.pop()
                found_any = False
                for file in current_dir.iterdir():
                    found_any = True
                    if file.is_file():
                        mtime = file.modified_datetime()
                        if mtime is not None and mtime < max_age:
                            remove_list.append(file)
                            if len(remove_list) >= max_count:
                                break
                    else:
                        work.append(file)
                if not (first or found_any):
                    current_dir.rmdir()
            if remove_list:
                archive_dir = self.get_config("archive_directory", None)
                if archive_dir is not None:
                    with self.get_handle(archive_dir, True) as archive:
                        if not archive.is_dir():
                            raise ValueError("should be a directory")
                        index_file = self.temp_dir() / "file_list.txt"
                        local_list = [index_file]
                        with open(index_file, "w") as h:
                            for idx, file in enumerate(remove_list, start=1):
                                h.write(f"{idx},{file.path()}\n")
                                local_path = self.temp_dir() / f"{idx}.{file.name}"
                                file.download(local_path)
                                local_list.append(local_path)
                        local_bundle = self.temp_dir() / f"{AwareDateTime.utcnow().strftime("%Y%m%d%H%M%S")}.tar.gz"
                        with tarfile.open(local_bundle, "w:gz") as bundle:
                            for file in local_list:
                                bundle.add(file)
                        remote = archive.child(local_bundle.name)
                        file_metadata = {
                            "Compression": "TAR_GZIP"
                        }
                        file_metadata.update(metadata)
                        remote.upload(local_bundle, storage_tier=storage_tier, metadata=file_metadata)
                for file in remove_list:
                    file.remove()


class RequestCleanupTask(ScheduledTask):
    app_config: zr.ApplicationConfig = None

    def __init__(self, **kwargs):
        super().__init__(process_name="web_intake_cleaner", process_version="1.0", **kwargs)
        self._requests_dir = None
        self._request_dir_failed = False
        self.set_defaults({"max_request_age_seconds": 3600})

    def get_requests_dir(self):
        if self._request_dir_failed:
            return None
        if self._requests_dir is None:
            self._requests_dir = self.app_config.as_path(("flask", "UPLOAD_FOLDER"))
            if not self._requests_dir:
                self._request_dir_failed = True
                self._log.error(
                    "Requests directory is not configured, cannot run cleanup"
                )
            if not (self._requests_dir.exists() and self._requests_dir.is_dir()):
                self._request_dir_failed = True
                self._log.error(
                    "Requests directory is not a directory, cannot run cleanup"
                )
            self._requests_dir = self._requests_dir / "requests"
        return self._requests_dir

    def execute(self):
        req_dir = self.get_requests_dir()
        if req_dir is None:
            return
        threshold = awaretime.AwareDateTime.utcnow() - datetime.timedelta(
            seconds=self.get_config("max_request_age_seconds")
        )
        for workflow_dir in req_dir.iterdir():
            if not workflow_dir.is_dir():
                continue
            for request_dir in workflow_dir.iterdir():
                if not request_dir.is_dir():
                    continue
                self._cleanup_request_directory(request_dir, threshold)

    def _cleanup_request_directory(
        self, request_dir: pathlib.Path, threshold: datetime.datetime
    ):
        timestamp_file = request_dir / ".timestamp"
        if not timestamp_file.exists():
            return
        with open(timestamp_file, "r") as h:
            try:
                dt = awaretime.AwareDateTime.utcfromisoformat(h.read())
                if dt > threshold:
                    return
            except ValueError:
                self._log.exception(
                    f"Error while checking datetime format in {request_dir}"
                )
                return
        for f in request_dir.iterdir():
            f.unlink(True)
        request_dir.rmdir()
