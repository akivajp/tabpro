# Description: Get the value of a field in a dictionary.

from collections import OrderedDict

from .split_path import split_path

def get_nested_field_value(
    data: OrderedDict | list,
    #field: str,
    field: str | int,
):
    if isinstance(data, list):
        if field.isdigit():
            index = int(field)
            if index < len(data):
                return data[index], True
            return None, False
        field, rest = split_path(field)
        if rest is not None:
            if field.isdigit():
                index = int(field)
                if index < len(data):
                    return get_nested_field_value(data[index], rest)
    if isinstance(data, dict):
        if field in data:
            return data[field], True
        if isinstance(field, int):
            if field in data:
                return data[field], True
            str_field = str(field)
            if str_field in data:
                return data[str_field], True
        elif isinstance(field, str):
            if field.isdigit():
                index = int(field)
                if index in data:
                    return data[index], True
            field, rest = split_path(field)
            if rest is not None and field in data:
                return get_nested_field_value(data[field], rest)
        else:
            raise TypeError(f'unsupported field type: {type(field)}')
    return None, False
