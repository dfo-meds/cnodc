"""Basic coercion and sanitization functions."""

import base64
import datetime
import enum
import math
import typing as t
from urllib.parse import quote

import unicodedata
from decimal import Decimal

from medsutil import json
from medsutil.awaretime import AwareDateTime
from medsutil.exceptions import CodedError
from medsutil.math import is_science_number

if t.TYPE_CHECKING:
    import numpy as np
    import numpy.typing as npt
    from numpy.ma.core import MaskedConstant

    import medsutil.types as ct


class CoercionError(CodedError):
    CODE_SPACE = "COERCION"


UNICODE_SPACES = "\t\u00a0\u180e\u2002\u2000\u2003\u2004\u2005\u2006\u2008\u2007\u2009\u200a\u200b\u202f\u205f\u3000\ufeff"
""" All space characters in Unicode """

UNICODE_DASHES = "\u058a\u05be\u1806\u2010\u2011\u2012\u2013\u2014\u2015\u2e3a\u2e3b\ufe58\ufe63\uff0d"
""" All dash characters in Unicode. """


VALID_METADATA_CHARACTERS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_:;.,\\/\"'?!(){}[]@<>=-+*#$&`|~^"
""" These characters are allowed in metadata """

VALID_FILENAME_CHARACTERS = (
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-."
)
""" These characters are allowed in filenames """

MAX_FILENAME_LENGTH = 255

RESERVED_FILENAMES = (
    "CON",
    "PRN",
    "AUX",
    "NUL",
    "COM1",
    "COM2",
    "COM3",
    "COM4",
    "COM5",
    "COM6",
    "COM7",
    "COM8",
    "COM9",
    "LPT1",
    "LPT2",
    "LPT3",
    "LPT4",
    "LPT5",
    "LPT6",
    "LPT7",
    "LPT8",
    "LPT9",
)
""" These filenames are NOT allowed """


def clean_wmo_id(wmo_id: str) -> str | None:
    """Converts a WMO ID to its 7 character form."""
    if not wmo_id:
        return None
    wmo_id = str(wmo_id)
    if len(wmo_id) <= 5:
        wmo_id = wmo_id.zfill(5)
        return f"{wmo_id[0:2]}00{wmo_id[2:]}"
    elif len(wmo_id) == 7:
        return wmo_id
    elif len(wmo_id) > 7:
        raise ValueError(f"Invalid WMO ID: {wmo_id}")
    else:
        return wmo_id.zfill(7)


def clean_wigos_id(wigos_id: str) -> str | None:
    """Converts a WIGOS ID to its A-B-C-D form."""
    if not wigos_id:
        return None
    pieces = [x.strip() for x in wigos_id.split("-")]
    if len(pieces) != 4:
        raise ValueError(f"Invalid WIGOS ID: {wigos_id}")
    for idx in range(3):
        # don't strip from 4, leading zeros are allowed as per WMO
        pieces[idx] = pieces[idx].lstrip("0") or "0"
    return "-".join(pieces)


def netcdf_bytes_to_string(
    byte_sequence: str | bytes | bytearray, encoding="utf-8"
) -> str:
    """Converts NetCDF characters to a Python string object, if necessary."""
    return DataCoercer.nc_bytes_as_string(byte_sequence, encoding)


def netcdf_string_to_vlen_bytes(s: t.Sequence[str] | str) -> npt.NDArray:
    """Converts a string (or a sequence of strings) into a variable-length NetCDF-compatible array."""
    return DataCoercer.string_as_nc_bytes(s)


def netcdf_string_to_bytes(s: t.Sequence[str] | str, fixed_len: int) -> npt.NDArray:
    """Converts a string (or a sequence of strings) into a fixed-length NetCDF-compatible array."""
    return DataCoercer.string_as_nc_bytes(s, fixed_len)


def utf_normalize_string(value: str) -> str:
    """Normalizes a string to be consistent.

    The exact procedure is:
    - Convert to UTF-8 NFC encoding
    - Replace Windows new lines with Linux new lines
    - Replace tabs with spaces
    - Replace all forms of spaces with the simple ASCII space
    - Replace all forms of dashes with the simple ASCII hyphen
    - Remove control and null characters
    - Remove leading and trailing whitespace
    - Replace two or more consecutive spaces with single spaces
    """
    return DataCoercer.as_normalized_string(value)


def unnumpy(numpy_val):
    """Converts any numpy-like objects into native Python objects, and replaces masked values with None."""
    return DataCoercer.numpy_as_native(numpy_val)


class DataCoercer:

    @staticmethod
    def as_filename(name: str, truncate_too_long: bool = False) -> str:
        name = "".join(x for x in name if x in VALID_FILENAME_CHARACTERS)
        name = name.rstrip(".")
        if name == "":
            raise CoercionError("Filename was empty or contained all invalid characters", 1000)
        if len(name) > MAX_FILENAME_LENGTH:
            if truncate_too_long:
                name = name[:MAX_FILENAME_LENGTH]
            else:
                raise CoercionError("Filename was too long", 1001)
        check_name = name if "." not in name else name[:name.find(".")]
        if check_name in RESERVED_FILENAMES:
            raise CoercionError("Filename was in the list of reserved filenames", 1002)

        return name

    @staticmethod
    def as_storage_metadata(value: t.Any) -> str:
        return quote(str(value), safe=VALID_METADATA_CHARACTERS)

    @staticmethod
    def as_float(f: ct.AcceptAsFloat) -> float:
        """Converts to a float."""
        if is_science_number(f):
            return float(f.nominal_value)
        else:
            return float(f)

    @staticmethod
    def nc_bytes_as_string(
        byte_sequence: str | bytes | bytearray, encoding="utf-8"
    ) -> str:
        """Converts a NetCDF byte sequence to a string."""
        if isinstance(byte_sequence, str):
            return DataCoercer.as_normalized_string(byte_sequence)
        return DataCoercer.as_normalized_string(
            b"".join(bytes(x) for x in byte_sequence)
            .replace(b"\x00", b"")
            .decode(encoding)
        )

    @staticmethod
    def string_as_nc_bytes(
        s: t.Sequence[str] | str, fixed_len: int | None = None
    ) -> npt.NDArray:
        """Converts a string (or a sequence of strings) into a fixed- or variable-length NetCDF-compatible array."""
        import numpy as np

        if fixed_len is not None:
            if isinstance(s, str):
                full_array = [s[b] if b < len(s) else "\x00" for b in range(fixed_len)]
            else:
                full_array = [
                    [x[b] if b < len(x) else "\x00" for b in range(fixed_len)]
                    for x in s
                ]
            return np.array(full_array, dtype="U1")
        else:
            if isinstance(s, str):
                s = [s]
            return np.array(s, dtype=object)

    @t.overload
    @staticmethod
    def numpy_as_native(x: np.float16 | np.float32 | np.float64) -> float: ...

    @t.overload
    @staticmethod
    def numpy_as_native(
        x: npt.NDArray[np.float16 | np.float32 | np.float64],
    ) -> list[float | None]: ...

    @t.overload
    @staticmethod
    def numpy_as_native(
        x: np.uint8
        | np.uint16
        | np.uint32
        | np.uint64
        | np.int8
        | np.int16
        | np.int32
        | np.int64,
    ) -> int: ...

    @t.overload
    @staticmethod
    def numpy_as_native(
        x: npt.NDArray[
            np.uint8
            | np.uint16
            | np.uint32
            | np.uint64
            | np.int8
            | np.int16
            | np.int32
            | np.int64
        ],
    ) -> list[int | None]: ...

    @t.overload
    @staticmethod
    def numpy_as_native(x: np.bool) -> bool: ...

    @t.overload
    @staticmethod
    def numpy_as_native(x: npt.NDArray[np.bool]) -> list[bool | None]: ...

    @t.overload
    @staticmethod
    def numpy_as_native(x: MaskedConstant) -> None: ...

    @t.overload
    @staticmethod
    def numpy_as_native[T: (int, float, str, bool, Decimal)](x: T) -> T: ...

    @t.overload
    @staticmethod
    def numpy_as_native[T: (int, float, str, bool, Decimal)](
        x: t.Sequence[T],
    ) -> list[T]: ...

    @t.overload
    @staticmethod
    def numpy_as_native[T](x: T) -> T: ...

    @staticmethod
    def numpy_as_native(x: t.Any) -> t.Any:
        """Converts a numpy value into native Python."""
        import numpy as np
        from numpy.ma.core import MaskedArray, MaskedConstant

        if x is None:
            return None
        elif isinstance(
            x,
            (
                np.int8,
                np.int16,
                np.int32,
                np.int64,
                np.uint8,
                np.uint16,
                np.uint32,
                np.uint64,
                np.bool,
                np.float16,
                np.float32,
                np.float64,
            ),
        ):
            return DataCoercer.numpy_as_native(x.item())
        elif isinstance(x, MaskedConstant):
            return None
        elif isinstance(x, str):
            return utf_normalize_string(x)
        elif isinstance(x, (int, bool)):
            return x
        elif isinstance(x, float):
            return x if not math.isnan(x) else None
        elif isinstance(x, Decimal):
            return x if not x.is_nan() else None
        elif isinstance(x, MaskedArray):
            if x.ndim > 0:
                return [DataCoercer.numpy_as_native(x) for x in x.tolist(None)]
            return DataCoercer.numpy_as_native(x.item())
        elif isinstance(x, np.ndarray):
            if x.ndim > 0:
                return [DataCoercer.numpy_as_native(x) for x in x.tolist()]
            return DataCoercer.numpy_as_native(x.item())
        elif isinstance(x, t.Sequence):
            return [DataCoercer.numpy_as_native(x) for x in x]
        else:
            return x

    @staticmethod
    def as_datetime(x: ct.AcceptAsDateTime) -> datetime.datetime:
        """Converts an object to a datetime."""
        if isinstance(x, datetime.datetime):
            return x
        if isinstance(x, datetime.date):
            return datetime.datetime(x.year, x.month, x.day)
        return datetime.datetime.fromisoformat(x)

    @staticmethod
    def as_awaretime(x: ct.AcceptAsDateTime) -> AwareDateTime:
        """Converts an object to a timezone aware datetime."""
        if isinstance(x, datetime.datetime):
            return AwareDateTime.from_datetime(x)
        elif isinstance(x, datetime.date):
            return AwareDateTime(x.year, x.month, x.day)
        else:
            return AwareDateTime.fromisoformat(x)

    @staticmethod
    def as_date(x: ct.AcceptAsDateTime) -> datetime.date:
        """Converts an object to a date."""
        if isinstance(x, datetime.datetime):
            return x.date()
        elif isinstance(x, datetime.date):
            return x
        else:
            return datetime.date.fromisoformat(x)

    @staticmethod
    def as_list[AcceptType, StoreType](
        obj: t.Iterable[AcceptType],
        value_coerce: t.Callable[[AcceptType], StoreType] | None = None,
        str_coerce: t.Callable[[str], t.Iterable[AcceptType]] | None = None,
    ) -> list[StoreType]:
        """Converts an object to a list, applying str and value coercion as well.
        :raises ValueError: If the value cannot be converted to a list.
        """
        if isinstance(obj, str):
            if str_coerce is not None:
                obj = str_coerce(obj)
            else:
                raise ValueError("Strings not accepted without string coercion method")
        if value_coerce is None:
            if isinstance(obj, list):
                return obj
            return [x for x in obj]
        return [value_coerce(x) for x in obj]

    @staticmethod
    def as_set[AcceptType, StoreType](
        obj: t.Iterable[AcceptType],
        value_coerce: t.Callable[[AcceptType], StoreType] | None = None,
        str_coerce: t.Callable[[str], t.Iterable[AcceptType]] | None = None,
    ) -> set[StoreType]:
        if isinstance(obj, str):
            if str_coerce is not None:
                obj = str_coerce(obj)
            else:
                raise ValueError("Strings not accepted without string coercion method")
        if value_coerce is None:
            if isinstance(obj, set):
                return obj
            return {x for x in obj}
        return {value_coerce(x) for x in obj}

    @staticmethod
    def as_dict[AcceptKeyType, AcceptType, StoreKeyType, StoreType](
        obj: t.Mapping[AcceptKeyType | StoreKeyType, AcceptType | StoreType] | str,
        key_coerce: t.Callable[[AcceptKeyType | StoreKeyType], StoreKeyType]
        | None = None,
        value_coerce: t.Callable[[AcceptType | StoreType], StoreType] | None = None,
        str_coerce: t.Callable[[str], dict[AcceptKeyType, AcceptType]] | None = None,
    ) -> dict[StoreKeyType, StoreType]:
        if str_coerce is not None and isinstance(obj, str):
            obj = str_coerce(obj)
        if key_coerce is None and value_coerce is None:
            if isinstance(obj, dict):
                return obj
            return {x: obj[x] for x in obj}
        elif key_coerce is None:
            return {x: value_coerce(obj[x]) for x in obj}
        elif value_coerce is None:
            return {key_coerce(x): obj[x] for x in obj}
        return {key_coerce(x): value_coerce(obj[x]) for x in obj}

    @staticmethod
    def as_enum[X](obj: ct.AcceptAsEnum[X], enum_type: type[X]) -> X:
        if obj is None or obj == "":
            return None
        if isinstance(obj, enum_type):
            return obj
        return enum_type(obj)

    @staticmethod
    def date_as_iso_string(x: datetime.date) -> str:
        return x.isoformat()

    @staticmethod
    def enum_as_value(obj: enum.Enum) -> t.Any:
        return obj.value

    @t.overload
    @staticmethod
    def as_json_string(
        d: t.Mapping[ct.SupportsString, ct.SupportsExtendedJson],
    ) -> ct.JsonDictString: ...

    @t.overload
    @staticmethod
    def as_json_string(d: t.Iterable[ct.SupportsExtendedJson]) -> ct.JsonListString: ...

    @t.overload
    @staticmethod
    def as_json_string(d: ct.SupportsExtendedJson) -> str: ...

    @staticmethod
    def as_json_string(d):
        return json.dumps(d)

    @t.overload
    @staticmethod
    def as_json_safe(
        d: t.Mapping[ct.SupportsString, ct.SupportsExtendedJson],
    ) -> dict[str, ct.SupportsNativeJson]: ...

    @t.overload
    @staticmethod
    def as_json_safe(
        d: t.Iterable[ct.SupportsExtendedJson],
    ) -> list[ct.SupportsNativeJson]: ...

    @t.overload
    @staticmethod
    def as_json_safe(d: ct.SupportsExtendedJson) -> ct.SupportsNativeJson: ...

    @staticmethod
    def as_json_safe(d):
        return json.clean_for_json(d)

    @staticmethod
    def as_i18n_text(v: ct.AcceptAsLanguageDict) -> ct.LanguageDict:
        if isinstance(v, str):
            return {"und": v}
        return v

    @staticmethod
    def as_memoryview(b: bytes | bytearray) -> memoryview:
        return memoryview(b)

    @staticmethod
    def as_bytes(b: bytes | bytearray) -> bytes:
        return bytes(b)

    @staticmethod
    def as_bytes_from_base64(b: bytes | bytearray | str) -> bytes:
        if isinstance(b, str):
            return base64.b64decode(b.encode("ascii"))
        return bytes(b)

    @staticmethod
    def as_base64(b: bytes) -> str:
        return base64.b64encode(b).decode("ascii")

    @staticmethod
    def as_bytearray(b: bytes | bytearray) -> bytearray:
        return bytearray(b)

    @staticmethod
    def iterable_as_memoryview(b: t.Iterable[bytes | bytearray]) -> memoryview:
        return memoryview(DataCoercer.iterable_as_bytearray(b))

    @staticmethod
    def iterable_as_bytes(b: t.Iterable[bytes | bytearray]) -> bytes:
        return b"".join(b)

    @staticmethod
    def iterable_as_bytearray(b: t.Iterable[bytes | bytearray]) -> bytearray:
        ba = bytearray()
        for byte_ in b:
            ba.extend(byte_)
        return ba

    @staticmethod
    def as_normalized_string(value: str) -> str:
        value = unicodedata.normalize("NFC", value)
        value = value.replace("\r\n", "\n")
        value = value.replace("\t", " ")
        for c in UNICODE_SPACES:
            value = value.replace(c, " ")
        for c in UNICODE_DASHES:
            value = value.replace(c, "-")
        value = (
            "".join(c for c in value if unicodedata.category(c) != "Cc" or c == "\n")
            .replace("\x00", "")
            .strip(" ")
        )
        while "  " in value:
            value = value.replace("  ", " ")
        return value


class DataValidator:
    @staticmethod
    def type_is[T](
        __obj: t.Any, /, required_type: type[T] | tuple[type[T], ...] | None = None
    ) -> t.TypeGuard[T]:
        if required_type is not None and not isinstance(__obj, required_type):
            raise ValueError("Invalid object type")
        return True

    @staticmethod
    def iterable_meets_all[T](
        __obj: t.Iterable[T], /, validators: list[t.Callable[[T], t.NoReturn]]
    ):
        for item in __obj:
            for v in validators:
                v(item)
        return True

    @staticmethod
    def mapping_meets_all[X, Y](
        __obj: t.Mapping[X, Y],
        /,
        key_validators: list[t.Callable[[X], t.NoReturn]] | None = None,
        value_validators: list[t.Callable[[Y], t.NoReturn]] | None = None,
    ):
        key_vs = key_validators or []
        value_vs = value_validators or []
        for key, value in __obj.items():
            for key_v in key_vs:
                key_v(key)
            for value_v in value_vs:
                value_v(value)
        return True


coerce = DataCoercer
require = DataValidator
