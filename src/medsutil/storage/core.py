import datetime
import enum
import pathlib
import typing as t
from contextlib import contextmanager

import zirconium
import zrlog
from autoinject import injector

from medsutil.awaretime import AwareDateTime
from medsutil.halts import HaltFlag
from medsutil.storage.azure_blob import AzureBlobHandle
from medsutil.storage.azure_files import AzureFileHandle
from medsutil.storage.ftp import FTPHandle
from medsutil.storage.interface import FilePath, StorageError, StorageTier
from medsutil.storage.local import LocalHandle


class AccessLevel(enum.Enum):
    General = "GENERAL"
    Embargoed = "EMBARGOED"
    Controlled = "CONTROLLED"
    Unknown = "UNKNOWN"


class SecurityLevel(enum.Enum):
    Unclassified = "UNCLASSIFIED"
    ProtectedA = "PROTECTED A"
    Unknown = "UNKNOWN"


class CompressionType(enum.Enum):
    GZIP = "GZIP"
    TAR = "TAR"
    ZIP = "ZIP"
    TAR_GZIP = "TAR_GZIP"
    NONE = "NONE"
    UNKNOWN = "UNKNOWN"


class PublicationPlan(enum.Enum):
    Unpublished = "NONE"
    DirectDownload = "DIRECT"
    ERDDAP = "ERDDAP"
    GEOSERVER = "GEOSERVER"


@injector.injectable_global
class StorageController:
    """Controller class that identifies the correct handler for a given string.

    https://STORAGE.blob.core.windows.net/CONTAINER -> AzureBlobHandle
    https://STORAGE.files.core.windows.net/SHARE -> AzureFileHandle
    ftp://PATH -> FTPHandle
    ftps://PATH -> FTPHandle
    ftpse://PATH -> FTPHandle
    sftp://PATH -> SFTPHandle
    (default or path-like) -> LocalHandle
    """

    config: zirconium.ApplicationConfig = None

    metadata_providers = None

    @injector.construct
    def __init__(self):
        self.handle_classes = [
            AzureFileHandle,
            AzureBlobHandle,
            FTPHandle,
            # SFTPHandle,
        ]
        self.default_handle = LocalHandle

    @contextmanager
    def handle(
        self, file_path: str | pathlib.Path | None, halt_flag: HaltFlag = None
    ) -> t.Generator[FilePath]:
        fp = t.cast(FilePath, self.get_filepath(file_path, halt_flag, True))
        with fp as fp:
            yield fp

    @staticmethod
    def add_metadata_provider(cb: t.Callable[[dict[str, t.Any]], dict[str, t.Any]]):
        if StorageController.metadata_providers is None:
            StorageController.metadata_providers = []
        StorageController.metadata_providers.append(cb)

    def get_filepath(
        self,
        file_path: str | pathlib.Path | None,
        halt_flag: HaltFlag | None = None,
        raise_ex: bool = False,
    ) -> FilePath | None:
        """Build an appropriate handle for the given file path."""
        if file_path is not None and file_path != "":
            if isinstance(file_path, str):
                file_path = self.normalize_file_path(file_path)
            if isinstance(file_path, pathlib.Path):
                return LocalHandle.build(str(file_path), halt_flag=halt_flag)
            for cls in self.handle_classes:
                if cls.supports(file_path):
                    return cls.build(file_path, halt_flag=halt_flag)
            if self.default_handle.supports(file_path):
                return self.default_handle.build(file_path, halt_flag=halt_flag)
        if raise_ex:
            raise StorageError(f"No handle supported for [{file_path}]", 9000)
        return None

    def normalize_file_path(self, file_path: str) -> str:
        if "://" in file_path and file_path.startswith("base:"):
            pos = file_path.find("://")
            base_name = file_path[5:pos]
            rel_path = file_path[pos + 3 :]
            actual_base = self.config.as_str(
                ("storage", "base_names", base_name), default=None
            )
            if actual_base is None:
                raise StorageError(f"No root path defined for {base_name}")
            if not actual_base.endswith("/"):
                actual_base += "/"
            return f"{actual_base}{rel_path}"
        else:
            return file_path

    @staticmethod
    def extend_metadata(metadata_: dict[str, t.Any] | None = None, **kwargs) -> dict[str, str]:
        metadata = metadata_ or {}
        metadata.update(kwargs)
        if StorageController.metadata_providers:
            for provider in StorageController.metadata_providers:
                metadata = provider(metadata)
        md = {}
        for x, y in metadata.items():
            if x.startswith("_"):
                continue
            value = StorageController.to_string(y)
            if value is not None:
                md[str(x)] = value
        return md

    @staticmethod
    def to_string(v) -> str | None:
        if isinstance(v, enum.Enum):
            return str(v.value)
        elif isinstance(v, datetime.date):
            return v.isoformat()
        elif v is True:
            return "YES"
        elif v is False:
            return "NO"
        return str(v)


# TODO: move this to a CNODC specific location but make sure it's always loaded
logger = zrlog.get_logger("cnodc.storage.metadata")

def extend_cnodc_metadata(metadata: dict[str, t.Any]) -> dict[str, t.Any]:

    # StorageTier validation
    tier = metadata.get("_tier", None)
    if tier == StorageTier.FREQUENT or tier == "frequent":
        metadata["StorageTier"] = "FREQUENT"
    elif tier == StorageTier.INFREQUENT or tier == "infrequent":
        metadata["StorageTier"] = "INFREQUENT"
    elif tier == StorageTier.ARCHIVAL or tier == "archival":
        metadata["StorageTier"] = "ARCHIVAL"
    elif "StorageTier" in metadata:
        del metadata["StorageTier"]

    # Validate compression flag
    compression = metadata.get("Compression", None)
    if compression is None or compression == "":
        if metadata.get("Gzip", "") == "YES":
            metadata["Compression"] = CompressionType.GZIP
        else:
            metadata["Compression"] = CompressionType.NONE
    else:
        try:
            _ = CompressionType(compression) if not isinstance(compression, CompressionType) else compression
        except ValueError:
            logger.exception(f"Unrecognized compression type [{compression}]")
            metadata["Compression"] = CompressionType.UNKNOWN
    # deprecated
    if "Gzip" in metadata:
        del metadata["Gzip"]

    release_date = metadata.get("ReleaseDate", None)
    access_level = metadata.get("AccessLevel", None)
    security_label = metadata.get("SecurityLabel", None)

    # Security Label
    if security_label is None or security_label == "":
        metadata["SecurityLabel"] = SecurityLevel.Unclassified
    else:
        try:
            _ = SecurityLevel(security_label)
        except ValueError:
            logger.exception(f"Unrecognized security label [{security_label}]")
            metadata["SecurityLabel"] = SecurityLevel.Unknown

    # Access level
    if access_level is None or access_level == "":
        if security_label is SecurityLevel.ProtectedA or security_label == "PROTECTED A":
            metadata["AccessLevel"] = AccessLevel.Controlled
        elif release_date:
            metadata["AccessLevel"] = AccessLevel.Embargoed
        else:
            metadata["AccessLevel"] = AccessLevel.General
    else:
        try:
            _ = AccessLevel(access_level)
        except ValueError:
            logger.exception(f"Unrecognized access level [{access_level}]")
            metadata["AccessLevel"] = AccessLevel.Unknown

    # Release date validation
    if release_date:
        if isinstance(release_date, str):
            try:
                release_date = AwareDateTime.fromisoformat(release_date)
            except ValueError:
                logger.exception("Invalid release date %s", release_date)
                release_date = None
                del metadata["ReleaseDate"]
    if release_date:
        auto_release = metadata.get("AutomatedRelease", None)
        if auto_release is None or auto_release == "":
            metadata["AutomatedRelease"] = "NO"
        else:
            metadata["AutomatedRelease"] = "NO" if auto_release is False or auto_release == "NO" else "YES"
    else:
        if "AutomatedRelease" in metadata:
            del metadata["AutomatedRelease"]
        if "ReleaseDate" in metadata:
            del metadata["ReleaseDate"]
    metadata["ProgramName"] = metadata.get("ProgramName", "UNKNOWN")
    metadata["Dataset"] = metadata.get("Dataset", "UNKNOWN")
    metadata["CostUnit"] = metadata.get("CostUnit", "UNKNOWN")
    metadata["PublicationPlan"] = metadata.get("PublicationPlan", "UNKNOWN")
    return metadata

StorageController.add_metadata_provider(extend_cnodc_metadata)
