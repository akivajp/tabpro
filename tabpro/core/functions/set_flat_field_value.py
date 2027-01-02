'''
Set a value in a flat row dictionary with a nested key.
'''

from collections import OrderedDict
from typing import Any

# NOTE:
#   辿れる入れ子の深さの上限。値の読み書きは再帰で行うため、Python の再帰の
#   上限 (既定で 1000) より十分に小さくしておく。
MAX_DEPTH = 100

def set_flat_field_value(
    flat_row: OrderedDict,
    target: str,
    value: Any,
    depth: int = 0,
):
    if depth >= MAX_DEPTH:
        shown = target if len(target) <= 40 else f'{target[:40]}...'
        raise ValueError(
            f'column {shown} is nested more than {MAX_DEPTH} levels deep'
        )
    if isinstance(value, dict):
        for key in value.keys():
            set_flat_field_value(flat_row, f'{target}.{key}', value[key], depth + 1)
    else:
        flat_row[target] = value
    return flat_row
