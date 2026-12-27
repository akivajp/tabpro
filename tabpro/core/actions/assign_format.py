from __future__ import annotations

import string

from .types import (
    AssignFormatConfig,
)

from typing import (
    TYPE_CHECKING,
)
if TYPE_CHECKING:
    from ..classes.row import Row
    from ..config import Config

from ..constants import (
    STAGING_FIELD,
    INPUT_FIELD,
)

class FieldFormatter(string.Formatter):
    '''
    書式の中の名前を、そのまま列名として扱う Formatter。

    NOTE:
        str.format は {user.name} を属性の参照、{0} を位置引数と解釈する。
        そのため、ネストした列や、--no-header で付く番号の列を使うと
        エラーになっていた。
    '''
    def parse(self, format_string):
        # NOTE:
        #   Python 3.14 以降は、{.NET} のように '.' で始まる名前の前に、
        #   位置引数の番号を補う。印を付けて、列名のまま受け取る。
        for literal, field_name, *rest in super().parse(format_string):
            if field_name and field_name.startswith('.'):
                field_name = f'\0{field_name}'
            yield (literal, field_name, *rest)

    def get_field(self, field_name, args, kwargs):
        field_name = field_name.removeprefix('\0')
        if field_name in kwargs:
            return kwargs[field_name], field_name
        try:
            return super().get_field(field_name, args, kwargs)
        except (AttributeError, IndexError, KeyError, TypeError):
            return f'__{field_name}__undefined__', field_name

    def format_field(self, value, format_spec):
        # NOTE:
        #   null を 'None' と書かず、空文字にする。{name!s} のように
        #   変換を指定した場合は、先に文字列になるため 'None' のまま。
        if value is None and not format_spec:
            return ''
        return super().format_field(value, format_spec)

def assign_format(
    row: Row,
    config: AssignFormatConfig,
):
    template = config.format
    params = {}
    for key, value in row.flat.items():
        for prefix in [
            f'{STAGING_FIELD}.{INPUT_FIELD}.',
            f'{STAGING_FIELD}.',
        ]:
            if key.startswith(prefix):
                rest = key[len(prefix):]
                params[rest] = value
    params.update(row.flat)
    row.staging[config.target] = FieldFormatter().vformat(template, (), params)
    return row

def setup_assign_format_action(
    config: Config,
    str_action: str,
    delimiter: str = ':',
):
    action_fields = str_action.split(delimiter, 1)
    if len(action_fields) != 2:
        raise ValueError(
            f'Expected 2 fields separated by ":": {str_action}'
        )
    action_name = action_fields[0].strip()
    assert action_name == 'assign-format'
    # NOTE:
    #   書式に '=' を含む指定 (例: label=a={id}) に対応するため maxsplit=1。
    #   以前は split('=') だったため書式に '=' が含まれると
    #   "Expected 2 fields" エラーになっていた。
    assignment_fields = action_fields[1].split('=', 1)
    if len(assignment_fields) != 2:
        raise ValueError(
            f'Expected 2 fields separated by "=": {action_fields[1]}'
        )
    target = assignment_fields[0].strip()
    format = assignment_fields[1].strip()
    config.actions.append(AssignFormatConfig(
        target = target,
        format = format,
    ))
    return config
