'''
ドット区切りの列名を、入れ子をたどる名前に分ける。
'''

import functools
import re

from ..constants import (
    INPUT_FIELD,
    STAGING_FIELD,
)

# NOTE:
#   前後のどちらかが空になる '.' は、区切りとみなさない。
#   'No.' のような見出しが {"No": {"": ...}} になっていたため。
regex_separator = re.compile(r'(?<=[^.])\.(?=[^.])')

# NOTE: 同じ列名について、行の数だけ繰り返し呼ばれる
@functools.lru_cache(maxsize=4096)
def split_path(field: str) -> tuple[str, str | None]:
    '''
    列名を、最初の名前と残りに分ける。

    Args:
        field: 列名 ('user.name' など)。

    Returns:
        (最初の名前, 残り) の組。区切りが無ければ、残りは None。
    '''
    # NOTE: '.NET' のような列も、ステージング領域の中に置けるようにする
    for reserved in (STAGING_FIELD, INPUT_FIELD):
        prefix = f'{reserved}.'
        if field.startswith(prefix) and len(field) > len(prefix):
            return reserved, field[len(prefix):]
    matched = regex_separator.search(field)
    if matched is None:
        return field, None
    return field[:matched.start()], field[matched.end():]

def split_path_all(field: str) -> list[str]:
    '''列名を、入れ子をたどる名前の並びに分ける。'''
    names = []
    rest: str | None = field
    while rest is not None:
        name, rest = split_path(rest)
        names.append(name)
    return names
