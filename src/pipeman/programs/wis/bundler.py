from medsutil.awaretime import AwareDateTime
from medsutil.byteseq import ByteSequenceReader
from medsutil.exceptions import CodedError
from medsutil.wis import WISMessageParser
from nodb.interface import NODBError
from nodb.wis import WISIncomingMessage
from pipeman.processing.scheduled_task import ScheduledTask


class WISMessageBundleTask(ScheduledTask):

    def __init__(self, **kwargs):
        super().__init__(
            process_name="wis_bundler",
            process_version="1.0",
            **kwargs
        )
        self.set_defaults({
            "output_directory_temp": None,
            "output_directory": None,
            "maximum_file_size": 1024 * 1024 * 100,
            "metadata": {
                "StoragePlan": "HOT",
                "PublicationPlan": "NONE",
                "Program": "WIS",
                "Dataset": "WIS_BUNDLE",
                "CostUnit": "CNODC",
                "AccessLevel": "GENERAL",
                "SecurityLabel": "UNCLASSIFIED",
                "Compression": "NONE",
            }
        })

    def execute(self):
        max_size = self.get_config("maximum_file_size", coerce=int, default=1024 * 1024 * 100)
        self.send_bundle("bufr", "BUFR", max_size)
        self.send_bundle("ascii", "TAC-%", max_size)

    def send_bundle(self, suffix: str, message_type_filter: str, max_size: int):
        output_dir = self.get_config("output_directory", None)
        if not output_dir:
            raise CodedError("Missing output_directory", 1005, code_space="WIS-BUNDLER")
        with self.get_handle(self.get_config("output_directory_temp"), True) as dir_handle:
            if not(dir_handle.exists() and dir_handle.is_dir()):
                raise CodedError("Directory does not exist", 1000, code_space="WIS-BUNDLER")
            temp_file = self.temp_dir() / "bundle"
            current_size = 0
            copied: list[WISIncomingMessage] = []
            with self.nodb as db:
                with open(temp_file, "wb") as temp:
                    for idx, unbundled in enumerate(WISIncomingMessage.find_unbundled(db, message_type=message_type_filter, supported_versions=1)):
                        temp_unbundle = self.temp_dir() / f"unbundled_{idx}.{suffix}"
                        with self.get_handle(unbundled.path, True) as handle:
                            handle.download(temp_unbundle)
                        with open(temp_unbundle, "rb") as handle:
                            parser = WISMessageParser(ByteSequenceReader(self._halt_flag.read_all(handle)), {})
                            messages = [x for x in parser.split_messages()]
                        content = []
                        next_size = 0
                        for message in messages:
                            header = message.gts_header
                            if header is None:
                                continue
                            content.append(header.encode("ascii"))
                            content.append(b"\n")
                            next_size += len(header) + 1
                            content.append(message.content)
                            content.append(b"\n\n")
                            next_size += len(message.content) + 2
                        if current_size == 0 or ((current_size + next_size) < max_size):
                            copied.append(unbundled)
                            for b in content:
                                temp.write(b)
                            current_size += next_size
                        else:
                            break
                if not copied:
                    return
                file_handle = self.send_via_file_queue(
                    db=db,
                    source_file=temp_file,
                    temp_dir=dir_handle,
                    final_dir=output_dir,
                    file_name=f"gts-{AwareDateTime.utcnow().strftime('%Y%m%d_%H%M%S')}.{suffix}",
                    metadata=self.get_config("metadata", None),
                )
                try:
                    for copied_message in copied:
                        copied_message.bundled = 1
                        db.update_object(copied_message)
                    db.commit()
                except NODBError:
                    if file_handle.exists():
                        file_handle.remove()
                    raise
