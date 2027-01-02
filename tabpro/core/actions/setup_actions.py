from __future__ import annotations
from typing import (
    TYPE_CHECKING,
)
if TYPE_CHECKING:
    from ..config import (
        Config,
    )

from collections import OrderedDict

from rich.console import Console
from rich.markup import escape

from ...logging import logger

from ..functions.as_boolean import as_boolean

from .assign import setup_assign_action
from .assign_constant import setup_assign_constant_action
from .assign_format import setup_assign_format_action
from .filter_row import setup_filter_action
from .omit_field import setup_omit_field_action
from .parse import setup_parse_action
from .replace_string import setup_replace_action

from . import types

# NOTE:
#   アクションごとに使えるオプション。assign-format と filter は
#   オプションを取らず、書式や条件の一部として読むため、ここには無い。
ACTION_OPTIONS: dict[str, list[str]] = {
    'assign': ['default', 'required', 'ignore-empty'],
    'assign-constant': ['type'],
    'assign-id': ['context', 'reverse'],
    'assign-length': [],
    'cast': ['as', 'required', 'default'],
    'filter-empty': [],
    'filter-not-empty': [],
    'join': ['delimiter'],
    'omit': ['purge'],
    'parse': ['as', 'required', 'default'],
    'parse-json': ['required'],
    'push': ['condition'],
    'replace': ['old', 'new', 'count', 'recursive'],
    'replace-string': ['old', 'new', 'count', 'recursive'],
    'split': ['delimiter'],
}

def warn_unknown_options(
    action_name: str,
    str_action: str,
    options: dict[str, str|bool],
    console: Console | None = None,
    no_warnings: bool = False,
) -> None:
    '''
    アクションに無いオプションの名前を警告する。

    NOTE:
        以前は黙って無視しており、defualt=0 のように書き間違えると、
        既定値や必須の指定が効かないまま出力ができていた。

    Args:
        action_name: アクションの名前。
        str_action: アクションの文字列全体。
        options: 指定されたオプション。
        console: 警告の出力先。
        no_warnings: 警告を抑止するかどうか (--no-warnings 対応)。
    '''
    if console is None or no_warnings or action_name not in ACTION_OPTIONS:
        return
    known = ACTION_OPTIONS[action_name]
    unknown = [name for name in options if name not in known]
    if not unknown:
        return
    supported = f'supported: {", ".join(known)}' if known else 'it takes no options'
    console.log(
        f'[yellow]warning: unknown option(s) {escape(str(unknown))} of the action '
        f'{escape(repr(str_action))} were ignored ({supported}; '
        f'an option value cannot contain a comma)[/yellow]'
    )

def setup_actions_with_args(
    config: Config,
    list_actions: list[str],
    action_delimiter: str = ':',
    console: Console | None = None,
    no_warnings: bool = False,
):
    logger.debug('list_actions: %s', list_actions)
    for str_action in list_actions:
        fields = str_action.split(action_delimiter)
        action_name = fields[0].strip()
        if action_name == 'assign-format':
            setup_assign_format_action(config, str_action, action_delimiter)
            continue
        if action_name == 'filter':
            setup_filter_action(config, str_action, action_delimiter)
            continue
        if len(fields) not in [2,3]:
            raise ValueError(
                'Action must have 2 or 3 delimiter-separated fields: ' +
                f'delimiter:{action_delimiter!r}, action string: {str_action!r}'
            )
        str_fields = fields[1].strip()
        if len(fields) == 3:
            str_options = fields[2].strip()
        else:
            str_options = ''
        options = OrderedDict()
        if str_options:
            for str_option in str_options.split(','):
                if '=' in str_option:
                    # NOTE:
                    #   maxsplit=1 により、値に '=' を含む指定
                    #   (例: default=a=b) でも最初の '=' のみで分割する。
                    #   以前は split('=') だったため 3 つ以上に分かれて
                    #   "too many values to unpack" でクラッシュしていた。
                    key, value = str_option.split('=', 1)
                    options[key.strip()] = value.strip()
                else:
                    options[str_option.strip()] = True
        warn_unknown_options(
            action_name, str_action, options, console, no_warnings,
        )
        fields = str_fields.split(',')
        for field in fields:
            if '=' in field:
                # NOTE: 値に '=' を含む指定 (例: label=x=y) に対応するため maxsplit=1
                target, source = field.split('=', 1)
                target = target.strip()
                source = source.strip()
            else:
                target = field.strip()
                source = field.strip()
            if action_name == 'assign':
                setup_assign_action(config, target, source, options)
                continue
            if action_name == 'assign-constant':
                setup_assign_constant_action(config, target, source, options)
                continue
            if action_name == 'assign-id':
                context = options.get('context', None)
                if context:
                    context = context.split(',')
                # NOTE: 'false' などの文字列が truthy にならないよう as_boolean を通す
                reverse = as_boolean(options.get('reverse', False))
                config.actions.append(types.AssignIdConfig(
                    target = target,
                    primary = [source],
                    context = context,
                    reverse = reverse,
                ))
                continue
            if action_name == 'assign-length':
                config.actions.append(types.AssignLengthConfig(
                    target = target,
                    source = source,
                ))
                continue
            if action_name == 'cast':
                # NOTE: 'false' などの文字列が truthy にならないよう as_boolean を通す
                required = as_boolean(options.get('required', False))
                as_type = options.get('as', 'literal')
                if as_type in ['boolean']:
                    as_type = 'bool'
                if as_type not in ['bool', 'int', 'float', 'str']:
                    raise ValueError(
                        f'Unsupported as type: {as_type}'
                    )
                assign_default = False
                default_value = None
                if 'default' in options:
                    assign_default = True
                    default_value = options['default']
                    if default_value in ['None', 'none', 'Null', 'null']:
                        default_value = None
                    elif as_type != 'str':
                        # NOTE:
                        #   default も as_type に沿って変換する。
                        #   文字列のまま流すと as=int の列に
                        #   '0' (文字列) が書かれてしまう。
                        try:
                            if as_type == 'bool':
                                default_value = as_boolean(default_value)
                            elif as_type == 'int':
                                default_value = int(default_value)
                            elif as_type == 'float':
                                default_value = float(default_value)
                        except ValueError:
                            raise ValueError(
                                f'invalid default for as={as_type}: '
                                f'{options["default"]!r}'
                            ) from None
                config.actions.append(types.CastConfig(
                    target = target,
                    source = source,
                    as_type = as_type,
                    required = required,
                    assign_default = assign_default,
                    default_value = default_value,
                ))
                continue
            if action_name == 'filter-empty':
                config.actions.append(types.FilterConfig(
                    field = target,
                    operator = 'empty',
                    value = '',
                ))
                continue
            if action_name == 'filter-not-empty':
                config.actions.append(types.FilterConfig(
                    field = target,
                    operator = 'not-empty',
                    value = '',
                ))
                continue
            if action_name == 'join':
                delimiter = options.get('delimiter', None)
                config.actions.append(types.JoinConfig(
                    target = target,
                    source = source,
                    delimiter = delimiter,
                ))
                continue
            if action_name == 'omit':
                setup_omit_field_action(config, target, options)
                continue
            if action_name == 'parse':
                setup_parse_action(config, target, source, options)
                continue
            if action_name == 'parse-json':
                # NOTE: 'false' などの文字列が truthy にならないよう as_boolean を通す
                required = as_boolean(options.get('required', False))
                config.actions.append(types.ParseConfig(
                    target = target,
                    source = source,
                    as_type = 'json',
                    required = required,
                ))
                continue
            if action_name == 'push':
                condition = options.get('condition', None)
                config.actions.append(types.PushConfig(
                    target = target,
                    source = source,
                    condition = condition,
                ))
                continue
            if action_name in ['replace', 'replace-string']:
                setup_replace_action(config, target, source, options)
                continue
            if action_name == 'split':
                delimiter = options.get('delimiter', None)
                if delimiter == '\\n':
                    delimiter = '\n'
                config.actions.append(types.SplitConfig(
                    target = target,
                    source = source,
                    delimiter = delimiter,
                ))
                continue
            raise ValueError(
                f'Unsupported action: {action_name}'
            )
    return config
