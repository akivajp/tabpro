from ..classes.row import Row
from .types import JoinConfig

def join_field(
    row: Row,
    config: JoinConfig,
):
    #value, found = search_column_value(row.nested, config.source)
    value, found = row.search(config.source)
    if found:
        delimiter = config.delimiter
        if delimiter is None:
            delimiter = ';'
        if delimiter == '\\n':
            delimiter = '\n'
        if isinstance(value, list):
            # NOTE:
            #   parse-json で生成された配列には数値などが混ざりうる。
            #   以前は str.join に直接渡していたため、非文字列の要素が
            #   1つでもあると TypeError で停止していた。文字列化して結合する。
            #   null の要素は 'None' という文字列にせず、空文字にする
            #   (要素を省くと、何番目の値かが分からなくなる)。
            value = delimiter.join(
                '' if item is None else str(item) for item in value
            )
        row.staging[config.target] = value
    return row
