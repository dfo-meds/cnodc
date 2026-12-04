"""Provides a frozen dictionary that is hashable.

Note that TypeError is raised if a mutable object is present in the dictionary.

.. attention::
    Python is introducing a native version in 3.15, we should consider replacing this.
"""

import collections.abc
import copy
import typing as t
from collections.abc import Hashable


class FrozenDict[X: Hashable, Y: Hashable](
    collections.abc.Mapping[X, Y], collections.abc.Hashable
):
    """A dictionary that cannot be modified after it is instantiated."""

    __slots__ = ("__hash", "__keys", "__values")

    def __init__(self, d: t.Mapping[X, Y] | None = None, **kwargs: Y):
        fd = {}
        for key, value in kwargs.items():
            self._add_hashable(key, value, fd)
        if d:
            for key, value in d.items():
                self._add_hashable(key, value, fd)
        self.__values: dict[X, Y] = fd
        self.__keys: list[X] = sorted(fd)
        self.__hash: int | None = None

    def __repr__(self) -> str:  # pragma: no coverage
        s = f"<{self.__class__.__name__}" + "{"
        s += ", ".join(f"{x!r}: {self.__values[x]!r}" for x in self.__keys)
        s += "}>"
        return s

    def __str__(self) -> str:  # pragma: no coverage
        s = "{"
        s += ", ".join(f"{x!r}: {self.__values[x]!r}" for x in self.__keys)
        s += "}"
        return s

    def __getitem__(self, item: X) -> Y:
        return copy.deepcopy(self.__values[item])

    def __iter__(self) -> t.Iterator[X]:
        return self.keys().__iter__()

    def __len__(self) -> int:
        return self.__keys.__len__()

    def __contains__(self, item: X) -> bool:
        return self.__keys.__contains__(item)

    def __eq__(self, other: t.Mapping) -> bool:
        try:
            my_keys = set(self.__keys)
            my_keys.update(other.keys())
            return all(self.get(k) == other.get(k) for k in my_keys)
        except AttributeError:
            return False

    def __ne__(self, other: t.Mapping) -> bool:
        return not self.__eq__(other)

    def __hash__(self) -> int:
        if self.__hash is None:
            data = []
            for key in self.__keys:
                data.append(hash(key))
                data.append(hash(self.__values[key]))
            self.__hash = hash(tuple(data))
        return t.cast(int, self.__hash)

    def __copy__(self) -> FrozenDict[X, Y]:
        return FrozenDict(self.__values)

    def __deepcopy__(self, memo) -> FrozenDict[X, Y]:
        return FrozenDict(copy.deepcopy(self.__values, memo))

    def keys(self) -> list[X]:
        return copy.deepcopy(self.__keys)

    def values(self) -> list[Y]:
        return copy.deepcopy(list(self.__values.values()))

    def items(self) -> t.Iterable[tuple[X, Y]]:
        for key in self.__keys:
            yield copy.deepcopy(key), copy.deepcopy(self.__values[key])

    def get[Z](self, item: X, /, default: Z = ...) -> Y | Z:
        if item not in self.__keys:
            if default is ...:
                raise KeyError(f"Missing key {item}")
            return default
        return self.__values[item]

    @staticmethod
    def _add_hashable(key: X, value: Y, d: dict[X, Y]):
        if not isinstance(key, t.Hashable):
            raise TypeError(f"Key [{key}] is not hashable")
        if not isinstance(value, t.Hashable):
            raise TypeError(f"Value [{key}={value}] is not hashable")
        d[key] = value
