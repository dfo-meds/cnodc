import typing as t

import medsutil.types as ct
from medsutil.awaretime import AwareDateTime
from medsutil.byteseq import ByteSequenceReader
from medsutil.exceptions import CodedError
from medsutil.ocproc2 import ParentRecord
from medsutil.ocproc2.codecs.base import BaseCodec, DecodeResult
from medsutil.wis import WISMessageParser, WISMessageType


class GtsSubDecoder:

    def decode_from_bytes(
        self,
        content: bytes,
        header: str,
        received_date: AwareDateTime | None = None,
    ) -> list[ParentRecord]:
        raise NotImplementedError  # pragma: no coverage (default)

    def supports_multiple_records(self) -> bool:
        raise NotImplementedError

    def encode_from_records(
        self, record: t.Iterable[ParentRecord], **kwargs
    ) -> t.Iterable[bytes | bytearray]:
        raise NotImplementedError

    def encode_from_record(
        self, record: ParentRecord, **kwargs
    ) -> t.Iterable[bytes | bytearray]:
        raise NotImplementedError

    def calculate_gts_header_date(self, header: str, rdate: AwareDateTime) -> str:
        pieces = header.split(" ", maxsplit=3)
        if len(pieces) < 3:
            raise ValueError("Invalid GTS header")
        yygggg = pieces[2]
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


class GtsCodec(BaseCodec):
    WHITESPACE = bytes([13, 10, 32, 3, 4, 0])

    FILE_EXTENSION = (".bufr",)

    def __init__(self, *args, **kwargs):
        from medsutil.ocproc2.codecs.wmo.ascii import (
            BathyJJVV,
            BuoyZZYY,
            TesacKKYY,
        )
        from medsutil.ocproc2.codecs.wmo.bufr import Bufr4Decoder

        super().__init__(*args, log_name="cnodc.codecs.gts", is_decoder=True, **kwargs)
        self._sub_codecs: dict[bytes, GtsSubDecoder] = {
            b"BUFR": Bufr4Decoder(),
            b"ZZYY": BuoyZZYY(),
            b"JJVV": BathyJJVV(),
            b"KKYY": TesacKKYY(),
            # b'NNXX': TrackObNNXX(),
            # b'MMXX': WaveObMMXX(),
        }
        self._skip_ascii = []

    @staticmethod
    def to_message_type_list(message_types: None | str | bytes | t.Iterable[bytes] | t.Iterable[str]) -> list[bytes] | None:
        if not message_types:
            return None
        elif isinstance(message_types, str):
            return [x.encode("ascii") for x in message_types.split(";")]
        elif isinstance(message_types, bytes):
            return [x for x in message_types.split(b';')]
        else:
            return [x.encode("ascii") if isinstance(x, str) else x for x in message_types]

    def _decode_messages(
        self, data: ct.ByteStrings, options: dict
    ) -> t.Iterable[DecodeResult]:
        parser = WISMessageParser(ByteSequenceReader(data))
        rdate = options.get("received_date", None)
        skip_to_index = int(options.get("skip_to_message_idx", None) or 0)
        accept_types = self.to_message_type_list(options.get("allowed_message_types"))
        reject_types = self.to_message_type_list(options.get("disallowed_message_types"))
        skip_unknowns = options.get("skip_unknowns", False)
        yield_skipped = options.get("yield_skipped", False)
        for idx, message in enumerate(parser.split_messages()):

            if skip_to_index > idx:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=message.original_header() + b'\n' + message.content)
                continue

            message_type = message.content[0:4]

            if accept_types and not message_type in accept_types:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=message.original_header() + b'\n' + message.content)
                continue

            if reject_types and message_type in reject_types:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=message.original_header() + b'\n' + message.content)
                continue

            if skip_unknowns and message.message_type is WISMessageType.UNKNOWN:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=message.original_header() + b'\n' + message.content)
                continue

            if message.content[0:4] in self._sub_codecs:
                try:
                    records = self._sub_codecs[message.content[0:4]].decode_from_bytes(
                        content=message.content,
                        header=message.original_header().decode('ascii'),
                        received_date=rdate
                    )
                    yield DecodeResult(
                        records=records,
                        original=message.original_header() + b'\n' + message.content,
                    )
                except Exception as e:
                    yield DecodeResult(
                        exc=e,
                        original=message.original_header() + b'\n' + message.content,
                    )

            else:
                yield DecodeResult(
                    original=message.original_header() + b'\n' + message.content,
                    exc=CodedError("No appropriate decoder found", 1000, code_space="GTS")
                )
