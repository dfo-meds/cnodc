import unittest as ut

from medsutil.awaretime import AwareDateTime
from medsutil.ocproc2 import ParentRecord
from medsutil.ocproc2.codecs import GtsCodec
from medsutil.ocproc2.codecs.wmo.ascii import AsciiDecoder
from medsutil.wis import WISMessageParser
from tests.helpers.base_test_case import sub_tests


class DummySubcodec(AsciiDecoder):
    def __init__(self):
        super().__init__("dummy", "1.0")
        self.messages = 0

    def decode_message(
        self,
        ascii_message: str,
        received_date: AwareDateTime | None = None,
    ):
        self.messages += 1
        record = ParentRecord()
        record.metadata["Content"] = ascii_message
        return [record]


class TestGtsCodec(ut.TestCase):

    @sub_tests([
        (None, None),
        ("AAAA", [b"AAAA"]),
        ("AAAA;BBBB", [b"AAAA", b"BBBB"]),
        (b"AAAA;BBBB", [b"AAAA", b"BBBB"]),
        (("AAAA", b"BBBB"), [b"AAAA", b"BBBB"]),
    ])
    def test_to_message_type_list(self, in_val, out_val):
        if out_val is None:
            self.assertIsNone(GtsCodec.to_message_type_list(in_val))
        else:
            self.assertEqual(GtsCodec.to_message_type_list(in_val), out_val)

    def test_accept_limit_no_yield(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        records = [x for x in codec.decode_messages([data], allowed_message_types="AAAA")]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_disallow_no_yield(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        records = [x for x in codec.decode_messages([data], disallowed_message_types="AAAA")]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "BBBB message2=")

    def test_skip_no_yield(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        records = [x for x in codec.decode_messages([data], skip_to_message_idx=1)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "BBBB message2=")

    def test_no_decoder_no_yield(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        records = [x for x in codec.decode_messages([data])]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_no_decoder(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        with self.assertLogs("ocproc2.codecs.gts", "ERROR"):
            records = [x for x in codec.decode_messages([data], yield_no_decoder=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_unknown_no_yield(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA message=\nBBBX message2="
        records = [x for x in codec.decode_messages([data], skip_unknowns=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_unknown(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA message=\nBBBX message2="
        with self.assertLogs("ocproc2.codecs.gts", "INFO"):
            records = [x for x in codec.decode_messages([data], skip_unknowns=True, yield_skipped=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_accept_limit(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        with self.assertLogs("ocproc2.codecs.gts", "INFO"):
            records = [x for x in codec.decode_messages([data], allowed_message_types="AAAA", yield_skipped=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "AAAA message=")

    def test_disallow(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        with self.assertLogs("ocproc2.codecs.gts", "INFO"):
            records = [x for x in codec.decode_messages([data], disallowed_message_types="AAAA", yield_skipped=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "BBBB message2=")

    def test_skip(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        codec._sub_codecs[b"BBBB"] = DummySubcodec()
        data = b"AAAA message=\nBBBB message2="
        with self.assertLogs("ocproc2.codecs.gts", "INFO"):
            records = [x for x in codec.decode_messages([data], skip_to_message_idx=1, yield_skipped=True)]
        self.assertEqual(1, len(records))
        self.assertEqual(records[0].metadata.best("Content", coerce=str, default=None), "BBBB message2=")

    def test_correction(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA00 AAAA 010101 CCC\nAAAA message=\n"
        with self.assertLogs("ocproc2.codecs.gts", "ERROR"):
            records = [x for x in codec.decode_messages([data])]
        self.assertEqual(0, len(records))

    def test_correction_allowed(self):
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        data = b"AAAA00 AAAA 010101 CCC\nAAAA message=\n"
        records = [x for x in codec.decode_messages([data], allow_corrections=True)]
        self.assertEqual(1, len(records))

    def test_dummy_decode_with_garbage(self):
        data = b"\x04 BAD HEADER\n\x04IOSC01 RJTD 170700\nAAAA message=\nIOSC01 RJTD 170100\n\nAAAA message2="
        codec = GtsCodec()
        codec._sub_codecs[b"AAAA"] = DummySubcodec()
        records = [x for x in codec.decode_messages([data])]
        self.assertEqual(2, len(records))
        self.assertEqual(2, codec._sub_codecs[b"AAAA"].messages)

    def test_gts_header(self):
        good_headers = [
            "IOSC01 RJTD 170700",
            "IOSC01 RJTD 170700 AAA",
            " IOSC01 RJTD 170700",
            "\rIOSC01 RJTD 170700",
            "\nIOSC01 RJTD 170700",
            "\x00IOSC01 RJTD 170700",
            "\x03IOSC01 RJTD 170700",
            "\x04IOSC01 RJTD 170700",
        ]
        bad_headers = [
            "",
            "foobar\tIOSC01 RJTD 170700",
            "IOSC01 RJTD  170700",
            "IOSC01RJTD  170700",
            "IOSC01  RJTD170700",
            "aAAA01 AAAA 000000",
            "AaAA01 AAAA 000000",
            "AAaA01 AAAA 000000",
            "AAAa01 AAAA 000000",
            "AAAA01 aAAA 000000",
            "AAAA01 AaAA 000000",
            "AAAA01 AAaA 000000",
            "AAAA01 AAAa 000000",
            "AAAAB0 AAAA 000000",
            "AAAA0B AAAA 000000",
            "AAAA00 AAAA A00000",
            "AAAA00 AAAA 0A0000",
            "AAAA00 AAAA 00A000",
            "AAAA00 AAAA 000A00",
            "AAAA00 AAAA 0000A0",
            "AAAA00 AAAA 00000A",
            "AAAA00 AAAA 000000AAAA",
            "AAAA00 AAAA 000000 aAA",
            "AAAA00 AAAA 000000 AaA",
            "AAAA00 AAAA 000000 AAa",
        ]
        for x in good_headers:
            with self.subTest(good_header=x):
                self.assertTrue(WISMessageParser.is_gts_header(x))
        for x in bad_headers:
            with self.subTest(bad_header=x):
                self.assertFalse(WISMessageParser.is_gts_header(x))
