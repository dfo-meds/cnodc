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
        received_date: AwareDateTime,
    ) -> list[ParentRecord]:
        raise NotImplementedError  # pragma: no coverage (default)

    def encode_from_records(
        self, record: t.Iterable[ParentRecord], **kwargs
    ) -> t.Iterable[bytes | bytearray]:
        raise NotImplementedError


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

        super().__init__(*args, log_name="ocproc2.codecs.gts", is_decoder=True, **kwargs)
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
        headers = {
            x: options.get(x, None)
            for x in WISMessageParser.ACCEPTED_HEADERS
        }
        parser = WISMessageParser(ByteSequenceReader(data), headers)
        skip_to_index = int(options.get("skip_to_message_idx", None) or 0)
        accept_types = self.to_message_type_list(options.get("allowed_message_types"))
        reject_types = self.to_message_type_list(options.get("disallowed_message_types"))
        yield_no_decoder = options.get("yield_no_decoder", False)
        allow_corrections = bool(options.get("allow_corrections", False))
        skip_unknowns = options.get("skip_unknowns", False)
        yield_skipped = options.get("yield_skipped", False)
        for idx, message in enumerate(parser.split_messages()):

            if skip_to_index > idx:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=b"".join(message.encode()))
                continue

            message_type = bytes(message.content[0:4])

            if accept_types and not message_type in accept_types:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=b"".join(message.encode()))
                continue

            if reject_types and message_type in reject_types:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=b"".join(message.encode()))
                continue

            if skip_unknowns and message.message_type is WISMessageType.UNKNOWN:
                if yield_skipped:
                    yield DecodeResult(skipped=True, original=b"".join(message.encode()))
                continue

            if (not allow_corrections) and message.is_correction:
                yield DecodeResult(exc=CodedError("Corrections not supported", 1001, code_space="GTS"), original=b"".join(message.encode()))
                continue

            if message_type in self._sub_codecs:
                try:
                    records = self._sub_codecs[message_type].decode_from_bytes(
                        content=message.content,
                        received_date=message.received_date
                    )
                    for record in records:
                        message.update_parent_record(record)
                    yield DecodeResult(
                        records=records,
                        original=b"".join(message.encode())
                    )
                except Exception as e:
                    yield DecodeResult(
                        exc=e,
                        original=b"".join(message.encode())
                    )

            else:
                if yield_no_decoder:
                    yield DecodeResult(
                        original=b"".join(message.encode()),
                        exc=CodedError("No appropriate decoder found", 1000, code_space="GTS")
                    )
