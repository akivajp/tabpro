# -*- coding: utf-8 -*-

import sys


from typing import (
    Any,
)

# 3-rd party modules

from rich.markup import escape

# local




from .io import (
    check_writer,
    get_loader,
    save,
)

from .classes.row import Row

from .console.views import (
    Panel,
)

from .progress import (
    Progress,
)

from .functions.split_path import split_path_all
from .functions.get_primary_key import get_primary_key, make_match_key

def set_diff(
    row: Row,
    field: str,
    value: Any,
    added: bool = True,
):
    *parents, last = split_path_all(field)
    if parents:
        head = '.'.join(parents)
        if added:
            row[f'diff.{head}.+{last}'] = value
        else:
            row[f'diff.{head}.-{last}'] = value
    else:
        if added:
            row[f'diff.+{field}'] = value
        else:
            row[f'diff.-{field}'] = value
    return row

def compare(
    path1: str,
    path2: str,
    output_path: str,
    query_keys: list[str],
    compare_keys: list[str] | None = None,
    limit: int | None = None,
    encoding: str | None = None,
    sheet: str | None = None,
    all_sheets: bool = False,
):
    progress = Progress(
        #redirect_stdout = False,
        #transient=True,
    )
    progress.start()
    console = progress.console
    #console.log('previous files: ', previous_files)
    #console.log('modification files: ', modification_files)
    console.log('file1: ', escape(str(path1)))
    console.log('file2: ', escape(str(path2)))
    console.log('query keys: ', query_keys)
    console.log('compare keys: ', compare_keys)
    list_dict_key_to_row: list[dict[Any, Row]] = [{},{}]
    # NOTE:
    #   照合には型を正準化したキーを用いる (merge と共通の規則)。
    #   差分出力には元のキーを表示するため、正準化前の値も覚えておく。
    dict_match_key_to_original: dict[Any, tuple] = {}
    set_query_values = set()
    if output_path:
        check_writer(output_path)
    # NOTE: progress を渡さないと、読み込みのメッセージが標準出力に出る
    loaders = [
        get_loader(
            path, progress=progress, limit=limit, encoding=encoding,
            sheet=sheet, all_sheets=all_sheets,
        )
        for path in [path1, path2]
    ]
    for loader_index, loader in enumerate(loaders):
        console.log('loading file: ', escape(str([path1, path2][loader_index])))
        dict_key_to_row = list_dict_key_to_row[loader_index] = {}
        for row_index, row in enumerate(loader):
            query_value = get_primary_key(row, query_keys)
            match_value = make_match_key(query_value)
            if match_value in dict_key_to_row:
                raise ValueError(
                    f'Key {query_value} already exists in file: {path1 if loader_index == 0 else path2}'
                )
            dict_key_to_row[match_value] = row
            dict_match_key_to_original[match_value] = query_value
            set_query_values.add(match_value)
    diff_rows: list[Row] = []
    # NOTE:
    #   キーは正準化により全て文字列の組になっているため、
    #   混在型フォールバックは不要になった。
    ordered_query_values = sorted(set_query_values)
    for match_value in ordered_query_values:
        query_value = dict_match_key_to_original[match_value]
        row1 = list_dict_key_to_row[0].get(match_value)
        row2 = list_dict_key_to_row[1].get(match_value)
        diff_row = Row()
        list_compare_keys = []
        if compare_keys is not None:
            list_compare_keys = compare_keys
        else:
            for row in [row1, row2]:
                if row is not None:
                    for key in row.keys():
                        if key not in list_compare_keys:
                            list_compare_keys.append(key)
        if len(query_value) == 1:
            key_field = 'key'
            key_value = query_value[0]
        else:
            key_field = 'keys'
            key_value = query_value
        if row2 is None:
            assert row1 is not None
            diff_row[f'-{key_field}'] = f'{key_value}'
            for key in list_compare_keys:
                if key in row1:
                    value = row1[key]
                    set_diff(diff_row, key, value, added=False)
        elif row1 is None:
            diff_row[f'+{key_field}'] = f'{key_value}'
            for key in list_compare_keys:
                if key in row2:
                    value = row2[key]
                    set_diff(diff_row, key, value, added=True)
        else:
            diff_row[key_field] = key_value
            for key in list_compare_keys:
                if key in row1:
                    if key in row2:
                        if row1[key] != row2[key]:
                            set_diff(diff_row, key, row1[key], added=False)
                            set_diff(diff_row, key, row2[key], added=True)
                    else:
                        set_diff(diff_row, key, row1[key], added=False)
                elif key in row2:
                    set_diff(diff_row, key, row2[key], added=True)
        # NOTE:
        #   片方にしか無い行は、比較する列を持たない場合も差分として報告する
        #   (以前は、そのような行の追加と削除が報告されなかった)。
        if len(diff_row) > 1 or row1 is None or row2 is None:
            diff_rows.append(diff_row)
    if compare_keys is not None and ordered_query_values:
        # NOTE:
        #   列名を間違えると、どの行にも違いが見つからず、
        #   「差分 0」という誤った結果になっていた。
        unfound_keys = [
            key for key in compare_keys
            if not any(
                key in row
                for dict_key_to_row in list_dict_key_to_row
                for row in dict_key_to_row.values()
            )
        ]
        if unfound_keys:
            console.log(
                f'[yellow]warning: --compare column(s) {escape(str(unfound_keys))} '
                f'were not found in any row of either file '
                f'and were not compared.[/yellow]'
            )
    console.log('# diff rows: ', len(diff_rows))
    if output_path is None:
        if sys.stdout.isatty():
            if len(diff_rows) > 0:
                console.print(Panel(
                    diff_rows[0].nested,
                    title='first diff row',
                    title_align='left',
                    border_style='yellow',
                ))
            else:
                console.print(Panel(
                    'no diff rows',
                    title='diff',
                    title_align='left',
                    border_style='green',
                ))
    else:
        save(
            diff_rows,
            output_path,
            progress=progress,
        )
    progress.stop()
