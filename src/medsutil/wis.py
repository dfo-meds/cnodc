import datetime
import enum
import hashlib
import typing as t

from medsutil.awaretime import AwareDateTime
from medsutil.byteseq import ByteSequenceReader
from medsutil import json, sanitize
from medsutil.ocproc2 import ParentRecord
from medsutil.vlq import vlq_encode


class WISMessageType(enum.Enum):
    BUFR = 1
    GRIB = 2
    TAC = 3
    UNKNOWN = 0


class WISMessage:

    def __init__(self,
                 message_type: WISMessageType,
                 content: bytes,
                 metadata: dict[str, str | None]):
        self.message_type = message_type
        self.content = content
        self.metadata = {x: y for x, y in metadata.items() if y is not None}
        for k, v in self.metadata.items():
            if isinstance(v, datetime.date):
                self.metadata[k] = v.isoformat()

    @property
    def message_long_type(self) -> str:
        if self.message_type is WISMessageType.BUFR:
            return "BUFR"
        elif self.message_type is WISMessageType.GRIB:
            return "GRIB"
        elif self.message_type is WISMessageType.TAC:
            return f"TAC-{self.content[0:4].decode("ascii")}"
        else:
            return "??"

    @property
    def gts1_designator(self) -> str | None:
        return self.metadata.get("gts1_designator", None)

    @property
    def gts1_processing_centre(self) -> str | None:
        return self.metadata.get("gts1_processing_center", None)

    @property
    def gts1_reporting_time(self) -> str | None:
        return self.metadata.get("gts1_reporting_time", None)

    @property
    def gts1_optional_group(self) -> str | None:
        return self.metadata.get("gts1_optional_group", None)

    @property
    def wis2_topic(self) -> str | None:
        return self.metadata.get("wis2_topic", None)

    @property
    def wis2_pub_time(self) -> str | None:
        return self.metadata.get("wis2_pub_time", None)

    @property
    def wis2_data_identifier(self) -> str | None:
        return self.metadata.get("wis2_data_identifier", None)

    @property
    def wis2_dataset_identifier(self) -> str | None:
        return self.metadata.get("wis2_dataset_identifier", None)

    @property
    def wis2_producer(self) -> str | None:
        return self.metadata.get("wis2_producer", None)

    @property
    def received_date(self) -> AwareDateTime:
        dt = self.metadata.get("received_date", None)
        if dt:
            return AwareDateTime.fromisoformat(dt).replace(microsecond=0)
        else:
            return AwareDateTime.utcnow().replace(microsecond=0)

    @property
    def is_correction(self) -> bool:
        code = self.gts1_optional_group
        return bool(code and code[0] in ("C", "A", "P"))

    @property
    def is_wis2_compatible(self) -> bool:
        return bool(self.wis2_topic and self.wis2_data_identifier)

    @property
    def is_gts_compatible(self) -> bool:
        return bool(self.gts1_designator and self.gts1_processing_centre and self.gts1_reporting_time)

    @property
    def supported_versions(self) -> int:
        versions = 0
        if self.is_wis2_compatible:
            versions += 2
        if self.is_gts_compatible:
            versions += 1
        return versions

    @property
    def message_id(self) -> str | None:
        if self.is_wis2_compatible:
            return self.metadata.get("wis2_message_id", None)
        if self.is_gts_compatible:
            return self.gts_header
        return None

    @property
    def gts_header(self) -> str | None:
        # TODO: should we build the YYGGgg group if its missing? It may not be included in the WIS 2.0 headers.
        if self.is_gts_compatible:
            header = f"{self.gts1_designator} {self.gts1_processing_centre} {self.gts1_reporting_time}"
            if self.gts1_optional_group:
                header += " " + str(self.gts1_optional_group)
            return header
        return None

    def file_name(self) -> str:
        file_name = self.message_id
        try:
            if file_name is not None:
                return sanitize.coerce.as_filename(file_name)
        except sanitize.CoercionError:
            pass
        return hashlib.sha256(self.content, usedforsecurity=False).hexdigest()

    def update_parent_record(self, record: ParentRecord):
        record.metadata["CNODCIsBroadcast"] = True
        if "CNODCDataMode" not in record.metadata:
            record.metadata["CNODCDataMode"] = "RT"
        if self.gts1_designator:
            record.metadata["GTSDesignator"] = self.gts1_designator
        if self.gts1_processing_centre:
            record.metadata["GTSCentre"] = self.gts1_processing_centre
        if self.gts1_reporting_time:
            record.metadata["GTSHeaderTime"] = self.gts1_reporting_time
            record.metadata["WISTime"] = self.calculate_gts_header_date(str(self.gts1_reporting_time), self.received_date)
        if self.gts1_optional_group:
            record.metadata["GTSOptionalGroup"] = self.gts1_optional_group
        if self.wis2_topic:
            record.metadata["WIS2Topic"] = self.wis2_topic
        if self.wis2_pub_time:
            record.metadata["WISTime"] = self.wis2_pub_time
        if self.wis2_producer:
            record.metadata["WIS2Producer"] = self.wis2_producer
        if self.wis2_data_identifier:
            record.metadata["WIS2DataID"] = self.wis2_data_identifier
        if self.wis2_dataset_identifier:
            record.metadata["WIS2DatasetID"] = self.wis2_dataset_identifier

    def encode(self) -> t.Iterator[bytes]:
        data = {
            "message_type": self.message_type.value,
            **self.metadata
        }
        encoded = json.dumpb(data)
        yield b"WJSN"
        yield vlq_encode(len(encoded))
        yield encoded
        yield vlq_encode(len(self.content))
        yield self.content

    @staticmethod
    def calculate_gts_header_date(yygggg: str, rdate: AwareDateTime) -> str:
        if len(yygggg) != 6:
            raise ValueError("GTS date component is invalid length")
        if not yygggg.isdigit():
            raise ValueError("GTS date component has invalid characters")
        day, hour, minute = int(yygggg[0:2]), int(yygggg[2:4]), int(yygggg[4:])
        dt_check = rdate.replace(day=day, hour=hour, minute=minute, second=0)
        # if in the future compared to rdate, then we need to go to the previous month
        if dt_check > rdate:
            if rdate.month == 1:
                dt_check = rdate.replace(
                    year=rdate.year - 1,
                    month=12,
                    day=day,
                    hour=hour,
                    minute=minute,
                    second=0,
                )
            else:
                dt_check = rdate.replace(
                    month=rdate.month - 1, day=day, hour=hour, minute=minute, second=0
                )
        return dt_check.isoformat()

    @staticmethod
    def decode(reader: ByteSequenceReader) -> WISMessage:
        reader.consume(7)
        header_size = reader.consume_vlq_int()
        header = json.load_dict(reader.consume(header_size))
        content_size = reader.consume_vlq_int()
        content = reader.consume(content_size)
        mtype = WISMessageType(header.pop("message_type"))
        return WISMessage(mtype, content, t.cast(dict[str, str | None], header))



class WISMessageParser:

    WHITESPACE = bytes([13, 10, 32, 3, 4, 0, 9])

    ACCEPTED_HEADERS: tuple[str, ...] = (
        "received",
        "topic",
        "pub-time",
        "data-id",
        "dataset-id",
        "producer",
        "message-id",
        "gts-ttaaii",
        "gts-cccc",
        "gts-yygggg",
        "gts-bbb",
    )

    def __init__(self,
                 reader: ByteSequenceReader,
                 submission_headers: dict[str, str | None | dict[str, str | int | None]]):
        self.reader = reader
        self._invalid_header: str | None = None
        self._invalid_buffer: list[bytes] = []
        self._headers = submission_headers
        if not self._headers.get("received", None):
            self._headers["received"] = AwareDateTime.utcnow().isoformat()

    def split_messages(self) -> t.Generator[WISMessage, None, None]:
        for header in self._find_headers():
            message = self._extract_message(header)
            if message is not None:
                yield message
        last_invalid = self._build_invalid_message()
        if last_invalid is not None:
            yield last_invalid

    def _extract_message(self, header: str) -> WISMessage | None:
        msg_type = self.reader.peek(4)
        if msg_type == b'BUFR':
            return self._extract_bufr_message(header)
        elif msg_type == b'GRIB':
            return self._extract_grib_message(header)
        elif msg_type[0] == msg_type[1] and msg_type[2] == msg_type[3]:
            return self._extract_tac_message(header)
        elif msg_type == b"WJSN":
            return WISMessage.decode(self.reader)
        else:
            return self._extract_invalid_message(header)

    def _extract_bufr_message(self, header: str):
        data = self.reader.peek(7)
        length = int.from_bytes(data[4:], "big")
        return WISMessage(
            WISMessageType.BUFR,
            self.reader.consume(length),
            self._extract_metadata(header)
        )

    def _extract_grib_message(self, header: str):
        data = self.reader.peek(16)
        length = int.from_bytes(data[8:], "big")
        return WISMessage(
            WISMessageType.GRIB,
            self.reader.consume(length),
            self._extract_metadata(header)
        )

    def _extract_tac_message(self, header: str):
        body = self.reader.consume_until(b"=", include_target=True)
        return WISMessage(
            WISMessageType.TAC,
            body,
            self._extract_metadata(header)
        )

    def _build_invalid_message(self):
        return_message = None
        if self._invalid_header is not None and self._invalid_buffer:
            return_message = WISMessage(
                WISMessageType.UNKNOWN,
                b''.join(self._invalid_buffer),
                self._extract_metadata(self._invalid_header)
            )
            self._invalid_buffer.clear()
        return return_message

    def _extract_invalid_message(self, header: str):
        return_message = None
        if self._invalid_header and header != self._invalid_header:
            return_message = self._build_invalid_message()
        self._invalid_header = header
        self._invalid_buffer.append(self.reader.consume_line(False))
        return return_message

    def _extract_metadata(self, header: str) -> dict[str, t.Any]:
        header_info: dict[str, str | int | None] = {
            "wis2_topic": t.cast(str | None, self._headers.get("topic", None)),
            "wis2_pub_time": t.cast(str | None, self._headers.get("pub-time", None)),
            "received_date": t.cast(str | None, self._headers.get("received", None)),
            "wis2_data_identifier": t.cast(str | None, self._headers.get("data-id", None)),
            "wis2_dataset_identifier": t.cast(str | None, self._headers.get("dataset-id", None)),
            "wis2_producer": t.cast(str | None, self._headers.get("producer", None)),
            "wis2_message_id": t.cast(str | None, self._headers.get("message-id", None)),
        }
        if header:
            pieces = header.split(" ")
            header_info.update({
                "gts1_designator": pieces[0],
                "gts1_processing_center": pieces[1],
                "gts1_reporting_time": pieces[2],
                "gts1_optional_group": pieces[3] if len(pieces) > 3 else None,
            })
        else:
            header_info.update({
                "gts1_designator": t.cast(str | None, self._headers.get("gts-ttaaii", None)),
                "gts1_processing_center": t.cast(str | None, self._headers.get("gts-cccc", None)),
                # These two below aren't in the spec, possibly should derive from reporting time
                "gts1_reporting_time": t.cast(str | None, self._headers.get("gts-yygggg", None)),
                "gts1_optional_group": t.cast(str | None, self._headers.get("gts-bbb", None)),
            })
        return header_info

    def _find_headers(self) -> t.Iterable[str]:
        header = ""
        self.reader.lstrip(self.WHITESPACE)
        while not self.reader.at_eof():
            test_line = self.reader.peek_line(True).decode("ascii", "replace")
            if self.is_gts_header(test_line):
                header = self.reader.consume_line(True).decode("ascii")
                self.reader.lstrip(self.WHITESPACE)
            yield header
            self.reader.lstrip(self.WHITESPACE)

    @staticmethod
    def is_gts_header(s: str) -> bool:
        s = s.strip(WISMessageParser.WHITESPACE.decode("ascii"))
        # Format is one of:
        # AAAA## AAAA ######
        # or
        # AAAA## AAAA ###### AAA
        # White space may be on either side
        len_s = len(s)
        if len_s not in (18, 22):
            return False
        if s[6] != " ":
            return False
        if s[11] != " ":
            return False
        if not s[0:4].isupper():
            return False
        if not s[7:11].isupper():
            return False
        if not s[4:6].isdigit():
            return False
        if not s[12:18].isdigit():
            return False
        if len_s == 22:
            if s[18] != " ":
                return False
            if not s[19:].isupper():
                return False
        return True
