import abc
import math
import typing as t
from medsutil import math as amath
import enum

class BinningMethod(enum.Enum):
    EQUAL_FREQUENCY = 1
    EQUAL_SIZE = 2
    NO_LOSS = 3


class SortMethod(enum.Enum):
    NONE = 0
    ASCENDING = 1
    DESCENDING = 2


class BinnableValue(abc.ABC):

    @abc.abstractmethod
    def quantize(self) -> str | None: ...

    @abc.abstractmethod
    def select(self, others: t.Iterable[BinnableValue | None]) -> t.Self: ...

    @abc.abstractmethod
    def __float__(self) -> float:
        ...

    def __lt__(self, other) -> bool:
        return float(self) < float(other)

    def __gt__(self, other) -> bool:
        return float(self) > float(other)


def binned[T: BinnableValue](coordinate_values: list[list[T | None]],
           parameter_values: list[list[T]],
           max_bins: int,
           primary_coordinate_index: int = 0,
           sort: SortMethod = SortMethod.NONE,
           quantize_coordinates: bool = True,
           quantize_values: bool = True,
           bin_method: BinningMethod = BinningMethod.EQUAL_FREQUENCY) -> tuple[list[list[T | None]], list[list[T | None]]]:
    list_size = None
    for x in (*coordinate_values, *parameter_values):
        if list_size is None:
            list_size = len(x)
        elif len(x) != list_size:
            raise ValueError("All lists of values must be the same length")
    if not list_size:
        return [], []

    if sort is not SortMethod.NONE and bin_method is not BinningMethod.EQUAL_SIZE:
        keys = sorted(((value, idx) for idx, value in enumerate(coordinate_values[primary_coordinate_index])), reverse=sort is SortMethod.DESCENDING)
        coordinate_values, parameter_values = _sort_lists(coordinate_values, parameter_values, keys)

    if bin_method is BinningMethod.EQUAL_FREQUENCY:
        coordinate_values, parameter_values = _bin_equal_frequency(list_size, coordinate_values, parameter_values, max_bins)
        list_size = len(coordinate_values)
    elif bin_method is BinningMethod.EQUAL_SIZE:
        coordinate_values, parameter_values = _bin_equal_size(list_size, coordinate_values, parameter_values, primary_coordinate_index, max_bins, sort_descending=sort is SortMethod.DESCENDING)
        list_size = len(coordinate_values)

    if quantize_coordinates:
        coordinate_values, parameter_values = _quantize_coordinates(
            list_size,
            coordinate_values,
            parameter_values
        )
        list_size = len(coordinate_values)

    if quantize_values:

        coordinate_values, parameter_values = _quantize_values(
            list_size,
            coordinate_values,
            parameter_values
        )

    return coordinate_values, parameter_values

def _sort_lists(coordinate_values, parameter_values, keys_index):
    return [
        [lst[k[1]] for k in keys_index]
        for lst in coordinate_values
    ], [
        [lst[k[1]] for k in keys_index]
        for lst in parameter_values
    ]


def _bin_equal_frequency(list_size: int,
                         coordinate_values: list[list[BinnableValue | None]],
                         parameter_values: list[list[BinnableValue | None]],
                         max_bins: int) -> tuple[list[list[BinnableValue | None]], list[list[BinnableValue | None]]]:
    items_per_bin = list_size / max_bins
    if items_per_bin <= 1:
        return coordinate_values, parameter_values
    new_coords = [[] for _ in range(0, len(coordinate_values))]
    new_params = [[] for _ in range(0, len(parameter_values))]

    last_idx = 0
    idx = 0
    while idx < list_size:
        end_idx = round(idx + items_per_bin)
        for pos in range(0, len(new_coords)):
            new_coords[pos].append(_select(
                coordinate_values[pos][last_idx:end_idx]
            ))
        for pos in range(0, len(new_params)):
            new_params[pos].append(_select(
                parameter_values[pos][last_idx:end_idx]
            ))
        idx += items_per_bin
        last_idx = end_idx

    return new_coords, new_params


def _bin_equal_size(list_size: int,
                    coordinate_values: list[list[BinnableValue | None]],
                    parameter_values: list[list[BinnableValue | None]],
                    equal_size_coordinate_index: int,
                    max_bins: int,
                    sort_descending: bool = False) -> tuple[list[list[BinnableValue | None]], list[list[BinnableValue | None]]]:
    coordinates = [x for x in coordinate_values[equal_size_coordinate_index] if x is not None]
    if not coordinates:
        raise ValueError("No values to bin on")
    min_value = float(min(coordinates))
    max_value = float(max(coordinates))
    bin_size = (max_value - min_value) / (max_bins - 2)
    by_bin: dict[int, tuple[list[list[BinnableValue | None]], list[list[BinnableValue | None]]]] = {}
    for idx in range(0, list_size):
        coord_value = coordinate_values[equal_size_coordinate_index][idx]
        if coord_value is None:
            bin_no = 0
        else:
            bin_no = math.floor((float(coord_value) - min_value) / bin_size) + 1
        if bin_no not in by_bin:
            by_bin[bin_no] = [[] for _ in coordinate_values], [[] for _ in parameter_values]
        for pos in range(0, len(coordinate_values)):
            by_bin[bin_no][0][pos].append(coordinate_values[pos][idx])
        for pos in range(0, len(parameter_values)):
            by_bin[bin_no][1][pos].append(parameter_values[pos][idx])

    new_coords = [[] for _ in range(0, len(coordinate_values))]
    new_params = [[] for _ in range(0, len(parameter_values))]
    for idx in sorted(by_bin, reverse=sort_descending):
        for pos in range(0, len(new_coords)):
            new_coords[pos].append(_select(by_bin[idx][0][pos]))
        for pos in range(0, len(new_params)):
            new_coords[pos].append(_select(by_bin[idx][1][pos]))
    return new_coords, new_params


def _quantize_values(list_size: int,
                     coordinate_values: list[list[BinnableValue | None]],
                     parameter_values: list[list[BinnableValue | None]]):
    one_ago = None
    two_ago = None
    remove_indexes = []
    for idx in range(0, list_size):
        rounded_params = []
        for pos in range(0, len(parameter_values)):
            param_val = parameter_values[pos][idx]
            if param_val is not None:
                rounded_params.append(param_val.quantize())
            else:
                rounded_params.append(None)
        r_params = tuple(rounded_params)
        if one_ago is not None and two_ago is not None and one_ago == r_params and two_ago == r_params:
            remove_indexes.append(idx - 1)
        two_ago = one_ago
        one_ago = r_params

    if not remove_indexes:
        return coordinate_values, parameter_values

    return [
        x for idx, x in enumerate(coordinate_values) if idx not in remove_indexes
    ], [
        x for idx, x in enumerate(parameter_values) if idx not in remove_indexes
    ]


def _quantize_coordinates(list_size: int,
                          coordinate_values: list[list[BinnableValue | None]],
                          parameter_values: list[list[BinnableValue | None]]) -> tuple[list[list[BinnableValue | None]], list[list[BinnableValue | None]]]:
    new_coordinates = [[] for _ in range(0, len(coordinate_values))]
    new_parameters = [[] for _ in range(0, len(parameter_values))]

    last_coordinates: tuple[str | None, ...] | None = None
    grouped_parameters: list[tuple[BinnableValue | None, ...]] = []

    def _extend_lists():
        if last_coordinates and grouped_parameters:
            new_p_tuple = _assemble_values(grouped_parameters)
            for i, new_c in enumerate(last_coordinates):
                new_coordinates[i].append(float(new_c) if new_c is not None else None)
            for i, new_p in new_p_tuple:
                new_parameters[i].append(new_p)
            grouped_parameters.clear()

    for idx in range(0, list_size):
        rounded_coordinates: list[str | None] = []
        for pos in range(0, len(coordinate_values)):
            coord_value = coordinate_values[pos][idx]
            if coord_value is not None:
                rounded_coordinates.append(coord_value.quantize())
            else:
                rounded_coordinates.append(None)
        coordinates_tuple = tuple(rounded_coordinates)
        if last_coordinates != coordinates_tuple:
            _extend_lists()
        last_coordinates = coordinates_tuple
        grouped_parameters.append(tuple(parameter_values[x][idx] for x in range(0, len(parameter_values))))
    _extend_lists()

    return new_coordinates, new_parameters


def _assemble_values(grouped_parameters: list[tuple[BinnableValue | None, ...]]) -> tuple[BinnableValue | None, ...]:
    parameter_list = []
    for idx in range(0, len(grouped_parameters[0])):
        parameter_list.append([g[idx] for g in grouped_parameters])
    return tuple(
        _select(x) for x in parameter_list
    )


def _select(inputs: list[BinnableValue | None]) -> BinnableValue | None | None:
    non_null = [x for x in inputs if x is not None]
    if not non_null:
        return None
    if len(non_null) == 1:
        return non_null[0]
    return non_null[0].select(non_null[1:])
