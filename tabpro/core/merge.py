# -*- coding: utf-8 -*-

import os

from collections import OrderedDict

from typing import (
    Any,
)

# 3-rd party modules

from rich.markup import escape


# local

from .. logging import logger

from . constants import (
    FILE_FIELD,
    ROW_INDEX_FIELD,
    FILE_ROW_INDEX_FIELD,
    STAGING_FIELD,
)

from . functions.search_column_value import search_column_value

from . io import (
    check_writer,
    get_loader,
    raise_error_if_output_overlaps,
    save,
)

from . classes.row import Row


from . progress import (
    Progress,
)

from .functions.get_primary_key import get_primary_key, make_match_key

def set_staging_values(
    row: Row,
    file_path: str,
    file_row_index: int,
):
    str_file_row_index = f'{file_path}:{file_row_index}'
    for key, value in [
        [FILE_FIELD, file_path],
        [FILE_ROW_INDEX_FIELD, str_file_row_index],
        [ROW_INDEX_FIELD, file_row_index],
    ]:
        if key not in row.staging:
            row.staging[key] = value

def merge(
    previous_files: list[str],
    modification_files: list[str],
    keys: list[str],
    allow_duplicate_conventional_keys: bool = False,
    allow_duplicate_modification_keys: bool = False,
    ignore_not_found: bool = False,
    output_base_data_file: str | None = None,
    output_modified_data_file: str | None = None,
    output_remaining_data_file: str | None = None,
    merge_fields: list[str] | None = None,
    merge_staging: bool = False,
    use_staging: bool = False,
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
    console.log('previous files: ', previous_files)
    console.log('modification files: ', modification_files)
    console.log('keys: ', keys)
    dict_key_to_row: dict[Any, Row] = OrderedDict()
    set_modified_keys = set()
    # NOTE: 修正された行を、同じキーを持つ別の行と区別するため id() で覚える
    set_modified_row_ids = set()
    all_base_rows = []
    all_modified_rows = []
    list_ignored_keys = []
    num_modified = 0
    # NOTE: 1行も書かない出力に見出しだけを書くため、元の表の列を覚えておく
    base_columns: list[str] | None = None
    # NOTE: 列名の間違いを最後に警告するため、まだ見つかっていない列を覚えておく
    unfound_merge_fields = list(merge_fields or [])
    num_modification_rows = 0
    # NOTE:
    #   CSV などの平らな表だけを扱うときは、'Q1' と 'Q1.1' がどちらも値を持つ
    #   別々の列でありうる。JSON が含まれるときだけ、入れ子の列とみなす。
    has_nested_input = any(
        str(path).lower().endswith(('.json', '.jsonl'))
        for path in previous_files + modification_files
    )
    if use_staging:
        merge_staging = True
    # NOTE:
    #   以前はここで get_writer() を呼んでいたが、streaming writer は
    #   構築時 (open('w')) に対象ファイルを truncate するため、後段の
    #   処理でエラーになると既存の出力先ファイルが空に化けていた。
    #   ここでは拡張子の検査だけを行う。
    for output_path in [
        output_base_data_file,
        output_modified_data_file,
        output_remaining_data_file,
    ]:
        if output_path:
            check_writer(output_path)
    # NOTE:
    #   実際の書き出しは全行を読み込んだ後に行うため入力は破壊されないが、
    #   出力先が入力や他の出力先と同じパスだと、書き出し時の truncate で
    #   既存のファイルが破壊される。読み込みの前に検出しておく。
    raise_error_if_output_overlaps(
        outputs=[
            (output_base_data_file, 'base output file'),
            (output_modified_data_file, 'modified output file'),
            (output_remaining_data_file, 'remaining output file'),
        ],
        input_files=previous_files + modification_files,
    )
    if not (
        output_base_data_file
        or output_modified_data_file
        or output_remaining_data_file
    ):
        # NOTE: 出力の指定を忘れると、何も書かずに成功で終わっていた
        console.log(
            '[yellow]warning: no output file was given; '
            'nothing will be written[/yellow]'
        )
    for previous_file in previous_files:
        if not os.path.exists(previous_file):
            raise FileNotFoundError(f'File not found: {previous_file}')
        loader = get_loader(
            previous_file,
            progress=progress,
            limit=limit,
            encoding=encoding,
            sheet=sheet,
            all_sheets=all_sheets,
        )
        #for index, row in enumerate(tqdm(
        #    loader,
        #    desc=f'Loading: {previous_file}',
        #    total=len(loader),
        #)):
        for index, row in enumerate(progress.track(
            loader,
            description='processing ...',
        )):
            set_staging_values(
                row,
                previous_file,
                index,
            )
            if base_columns is None:
                base_columns = list(row.flat.keys())
            primary_key = get_primary_key(row, keys)
            # NOTE:
            #   照合には型を正準化したキーを用いる。入力形式によっては
            #   SQLite 由来の int と Excel 由来の str のように型が混ざる。
            #   '01' と '1' は文字列として別の値なので区別は保たれる。
            match_key = make_match_key(primary_key)
            if not allow_duplicate_conventional_keys:
                if match_key in dict_key_to_row:
                    raise ValueError(
                        f'duplicate key: {primary_key} '
                        f'at row {index} of {previous_file}'
                    )
            dict_key_to_row[match_key] = row
            all_base_rows.append(row)
        if base_columns is None and loader.columns:
            # NOTE: 行があれば付いていたはずの、出どころの列も含める
            base_columns = list(dict.fromkeys([
                *loader.columns,
                *(
                    f'{STAGING_FIELD}.{field}' for field in
                    [FILE_FIELD, FILE_ROW_INDEX_FIELD, ROW_INDEX_FIELD]
                ),
            ]))
    for modification_file in modification_files:
        if not os.path.exists(modification_file):
            raise FileNotFoundError(f'File not found: {modification_file}')
        loader = get_loader(
            modification_file,
            progress=progress,
            limit=limit,
            encoding=encoding,
            sheet=sheet,
            all_sheets=all_sheets,
        )
        for index, row in enumerate(progress.track(
            loader,
            description='processing ...',
        )):
            set_staging_values(
                row,
                modification_file,
                index,
            )
            num_modification_rows += 1
            if unfound_merge_fields:
                unfound_merge_fields = [
                    field for field in unfound_merge_fields
                    if not search_column_value(row.nested, field)[1]
                ]
            primary_key = get_primary_key(row, keys)
            match_key = make_match_key(primary_key)
            if match_key not in dict_key_to_row:
                if ignore_not_found:
                    logger.debug('primary_key not found in previous files: %s', primary_key)
                    list_ignored_keys.append(primary_key)
                    continue
                logger.error('index: %s', index)
                raise ValueError(f'key not found: {primary_key}')
            target_row = dict_key_to_row[match_key]
            if match_key in set_modified_keys:
                if not allow_duplicate_modification_keys:
                    logger.error('index: %s', index)
                    raise ValueError(f'duplicate key: {primary_key}')
                #console.log('skipped duplicate key: ', primary_key)
            else:
                all_modified_rows.append(target_row)
            # NOTE:
            #   以前はここで引数の merge_fields 自体を書き換えていたため、
            #   最初の1行が持つ列が以降の全ての行・全てのファイルに
            #   使い回されていた。行ごとに列構成が異なる修正ファイル
            #   (手作業で編集された表や、作業者ごとに異なるファイル) では、
            #   最初の行に無い列の修正が無言で失われていた。
            if merge_fields is None:
                target_fields = [
                    field for field in row.flat.keys()
                    if not field.startswith(f'{STAGING_FIELD}.')
                ]
            else:
                target_fields = list(merge_fields)
            if merge_staging and STAGING_FIELD not in target_fields:
                target_fields.append(STAGING_FIELD)
            #logger.debug('merge fields: %s', target_fields)
            for field in target_fields:
                value, found = search_column_value(row.nested, field)
                #logger.debug('field: %s', field)
                #logger.debug('found: %s', found)
                #logger.debug('value: %s', value)
                if found:
                    if has_nested_input:
                        target_row.replace(field, value)
                    else:
                        target_row[field] = value
            set_modified_keys.add(match_key)
            set_modified_row_ids.add(id(target_row))
            num_modified += 1
    console.log('# modifications: ', num_modified)
    console.log('# modified rows: ', len(all_modified_rows))
    if unfound_merge_fields and num_modification_rows > 0:
        # NOTE:
        #   列名を間違えると、何も反映されないのに、修正した件数だけが
        #   表示されて正常に終わっていた。
        console.log(
            f'[yellow]warning: --merge-fields column(s) '
            f'{escape(str(unfound_merge_fields))} were not found in any row of '
            f'the modification files and were not merged.[/yellow]'
        )
    if ignore_not_found:
        logger.debug('# ignored keys: %s', len(list_ignored_keys))
    if output_base_data_file:
        save(
            all_base_rows,
            output_base_data_file,
            progress=progress,
            columns=base_columns,
        )
    if output_modified_data_file:
        save(
            all_modified_rows,
            output_modified_data_file,
            progress=progress,
            columns=base_columns,
        )
    if output_remaining_data_file:
        # NOTE:
        #   以前はキーごとに1行だけを見ていたため、重複を許した場合に、
        #   同じキーを持つ行がどの出力にも現れず、黙って消えていた。
        remaining_rows = [
            row for row in all_base_rows
            if id(row) not in set_modified_row_ids
        ]
        console.log('# remaining rows: ', len(remaining_rows))
        save(
            remaining_rows,
            output_remaining_data_file,
            progress=progress,
            columns=base_columns,
        )
    progress.stop()
