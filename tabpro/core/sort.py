# -*- coding: utf-8 -*-

import math
import os
import sys


from typing import (
    Any,
)

# 3-rd party modules

from . progress import Progress

# local

from .classes.row import Row

from . io import (
    check_writer,
    get_loader,
    get_writer,
)

from . console.views import (
    Panel,
)

from .functions.get_primary_key import get_primary_key

def parse_number(
    value: Any,
) -> int | float | None:
    '''
    値を数値として解釈する。

    NOTE:
        整数は float にしない。桁数の多い ID の大小が区別できなくなり、
        さらに大きな整数では OverflowError になるため。
        NaN は大小を比べられず、混ざると他の値の並びまで崩れるため、
        数値として扱わない。

    Args:
        value: 解釈する値。

    Returns:
        数値。数値として解釈できない場合は None。
    '''
    if isinstance(value, int):
        return value
    text = str(value).strip()
    try:
        return int(text)
    except ValueError:
        pass
    try:
        number = float(text)
    except ValueError:
        return None
    return None if math.isnan(number) else number

def make_sort_key(
    primary_key: tuple,
    numeric: bool,
):
    '''
    ソートに用いるキーを組み立てる。

    Args:
        primary_key: キー列の値の組。
        numeric: 数値として解釈できる値を数値順に並べるかどうか。
            False の場合は値をそのまま用いる (文字列は辞書順)。

    Returns:
        ソートに用いるキー。
    '''
    if not numeric:
        return primary_key
    parts = []
    for value in primary_key:
        number = parse_number(value)
        if number is not None:
            parts.append((0, number))
        else:
            # NOTE:
            #   数値として解釈できない値は数値の後ろに、
            #   文字列としての順序で並べる。
            #   グループ番号 (0 / 1) を先頭に置くことで、
            #   数値と文字列が混ざっても要素同士の比較が型不一致にならない。
            parts.append((1, str(value)))
    return tuple(parts)

def sort(
    sort_keys: list[str] | str,
    input_files: list[str],
    output_file: str | None = None,
    reverse: bool = False,
    numeric: bool = False,
    limit: int | None = None,
    encoding: str | None = None,
    sheet: str | None = None,
    all_sheets: bool = False,
):
    progress = Progress(
        redirect_stdout = False,
    )
    progress.start()
    console = progress.console
    console.log('input_files: ', input_files)
    console.log('numeric: ', numeric)
    if output_file:
        check_writer(output_file)
    all_input_row_items: list[tuple[Any, Row]] = []
    # NOTE: 1行も無い場合に見出しだけを書くため、入力の見出しを覚えておく
    input_columns: list[str] | None = None
    for input_file in input_files:
        if not os.path.exists(input_file):
            raise FileNotFoundError(f'File not found: {input_file}')
        loader = get_loader(
            input_file,
            progress=progress,
            limit=limit,
            encoding=encoding,
            sheet=sheet,
            all_sheets=all_sheets,
        )
        for index, row in enumerate(loader):
            primary_key = get_primary_key(row, sort_keys)
            all_input_row_items.append(
                (make_sort_key(primary_key, numeric), row)
            )
        if input_columns is None:
            input_columns = loader.columns
    # NOTE:
    #   空入力でもエラーにせず空のファイルを出力する。
    #   convert と同様に、上流の filter で全行が除外された場合など
    #   パイプラインの途中で入力が空になるケースを正常系として扱う。
    console.log('# input rows: ', len(all_input_row_items))
    if all_input_row_items:
        console.log('sorting rows...')
    try:
        all_input_row_items.sort(
            key=lambda x: x[0],
            reverse=reverse,
        )
    except TypeError:
        # NOTE:
        #   JSON 由来のデータではキーに数値と文字列が混ざりうるため、
        #   混在時に TypeError で停止する代わりに文字列に揃えて並べる。
        all_input_row_items.sort(
            key=lambda x: tuple(str(item) for item in x[0]),
            reverse=reverse,
        )
    if output_file is None and sys.stdout.isatty():
        if len(all_input_row_items) > 0:
            console.print(Panel(
                all_input_row_items[0][1].nested,
                title='first row',
                title_align='left',
                border_style='cyan',
            ))
        else:
            # NOTE: 空入力のときは参照する行が無いため、その旨を表示する
            console.print(Panel(
                'no rows to sort',
                title='sort',
                title_align='left',
                border_style='green',
            ))
    elif output_file:
        # NOTE: 途中で失敗した場合は書きかけを捨て、既存の出力先を残す
        with get_writer(
            output_file,
            progress=progress,
        ) as writer:
            for key, row in all_input_row_items:
                writer.push_row(row)
            if not all_input_row_items:
                # NOTE: 見出しに同じ列名が2つあっても、出力の列は1つになる
                writer.write_header_only(list(dict.fromkeys(input_columns or [])))
    progress.stop()
