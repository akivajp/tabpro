# -*- coding: utf-8 -*-

import os
import sys

# 3-rd party modules

from rich.markup import escape

from . progress import Progress

# local

from .. logging import logger

from . config import (
    Config,
    setup_config,
    setup_pick_with_args,
)
from . constants import (
    FILE_FIELD,
    ROW_INDEX_FIELD,
    FILE_ROW_INDEX_FIELD,
    INPUT_FIELD,
    STAGING_FIELD,
)

from .actions import (
    do_actions,
    remap_columns,
    setup_actions_with_args,
)

from .actions.types import (
    GlobalStatus,
    OmitConfig,
)

from . io import (
    abort_writers,
    close_writers,
    get_loader,
    get_writer,
    raise_error_if_output_overlaps,
)

from . console.views import Panel

from . classes.row import Row

def raise_error_if_output_overlaps_input(
    input_files: list[str],
    output_file: str | None,
    output_file_filtered_out: str | None,
):
    '''
    出力先が入力ファイル、あるいは他の出力先と同じパスであればエラーにする。

    NOTE:
        convert は入力をストリーミング処理しながら出力を書くため、
        出力先が入力と同じパスだと出力の truncate が入力の読み込みと
        競合し、入力ファイルが空に化ける (データ消失)。
        出力先同士が同じパスでも、先に開かれた writer の出力が
        後から開かれた writer に破壊される。
        検出処理の実体は io.raise_error_if_output_overlaps にあり、
        validate / merge でも共用している。

    Raises:
        ValueError: 出力先がいずれかの入力ファイル、あるいは
            他の出力先と同一の場合。
    '''
    raise_error_if_output_overlaps(
        outputs=[
            (output_file, 'output file'),
            (output_file_filtered_out, 'filtered-out output file'),
        ],
        input_files=input_files,
    )

def get_header_columns(
    input_columns: list[str],
    config: Config,
) -> list[str]:
    '''
    1行も出力しない場合に、見出しとして書く列名を求める。

    行があれば出力されるはずの列に合わせる。アクションの結果は
    --pick しない限り出力されないため、入力の列から --pick か
    omit の分だけを変える。

    Args:
        input_columns: 入力の列名。
        config: 変換の設定。

    Returns:
        見出しにする列名。
    '''
    def is_child(column: str, parent: str) -> bool:
        # NOTE: 'No.' は 'No' の下の列ではなく、別の列とみなす
        return column.startswith(f'{parent}.') and column != f'{parent}.'
    # NOTE: 見出しに同じ列名が2つあっても、出力の列は1つになる
    columns = [
        column for column in dict.fromkeys(input_columns)
        if not column.startswith(f'{STAGING_FIELD}.')
    ]
    if config.pick:
        picked = []
        for pick in config.pick:
            # NOTE: オブジェクトの列は、入れ子の列に展開して出力される
            children = [
                pick.target + column[len(pick.source):] for column in columns
                if is_child(column, pick.source)
            ]
            picked.extend(children or [pick.target])
        return list(dict.fromkeys(picked))
    omitted = tuple(
        action.field for action in config.actions
        if isinstance(action, OmitConfig)
    )
    return [
        column for column in columns
        if not any(
            column == field or is_child(column, field)
            for field in omitted
        )
    ]

def convert(
    input_files: list[str],
    output_file: str | None = None,
    output_file_filtered_out: str | None = None,
    config_path: str | None = None,
    output_debug: bool = False,
    list_actions: list[str] | None = None,
    list_pick_columns: list[str] | None = None,
    action_delimiter: str = ':',
    verbose: bool = False,
    ignore_file_rows: list[str] | None = None,
    no_header: bool = False,
    sheet: str | None = None,
    all_sheets: bool = False,
    limit: int | None = None,
    encoding: str | None = None,
    no_warnings: bool = False,
):
    #console = Console()
    progress = Progress(
        #console = console,
        redirect_stdout = False,
    )
    progress.start()
    console = progress.console
    logger.info('input_files: %s', input_files)
    set_ignore_file_rows = set()
    # NOTE:
    #   実際にどの行の除外に使われたかを記録する。
    #   --ignore の指定にタイポがあると1行も一致せず、除外したつもりの
    #   行が黙って納品物に残るため、未一致のエントリを最後に警告する。
    set_matched_ignore_file_rows = set()
    global_status = GlobalStatus()
    # NOTE:
    #   出力先が入力と同じパスだと入力が空に化けるため、
    #   何よりも先にチェックする。
    raise_error_if_output_overlaps_input(
        input_files,
        output_file,
        output_file_filtered_out,
    )
    config = setup_config(
        config_path,
        console=console,
        no_warnings=no_warnings,
    )
    #console.log('config: ', config)
    if ignore_file_rows:
        set_ignore_file_rows = set(ignore_file_rows)
    if list_pick_columns:
        setup_pick_with_args(config, list_pick_columns)
    if list_actions:
        setup_actions_with_args(
            config,
            list_actions,
            action_delimiter=action_delimiter,
            console=console,
            no_warnings=no_warnings,
        )
    if not output_file and not output_file_filtered_out and not no_warnings:
        # NOTE: 出力の指定を忘れると、何も書かずに成功で終わっていた
        console.log(
            '[yellow]warning: no output file was given; '
            'nothing will be written[/yellow]'
        )
    writer = None
    if output_file:
        writer = get_writer(
            output_file,
            progress=progress,
        )
        if config.pick:
            # NOTE: 最初の行に無い列が後から現れても、--pick の順に並べる
            writer.column_order = [pick.target for pick in config.pick]
    # NOTE:
    #   除外行も溜めずに書き出す。以前は全件をメモリに保持していたため、
    #   除外行が多いと、入力の大きさに比例してメモリを消費していた。
    writer_filtered_out = None
    if output_file_filtered_out:
        try:
            writer_filtered_out = get_writer(
                output_file_filtered_out,
                progress=progress,
            )
        except BaseException:
            if writer:
                writer.abort()
            raise
    num_stacked_rows = 0
    # NOTE: 1行も出力しない場合に見出しだけを書くため、入力の列を覚えておく
    input_columns: list[str] | None = None
    # NOTE:
    #   --pick に存在しない列を指定すると、以前は黙って出力が欠けていた
    #   (タイポに気づかないまま納品物ができる)。ただし複数ファイル連結時は
    #   「一部のファイルにしか無い列」を寛容に扱う意図もあるため、行ごとに
    #   ではなく、1つのファイル内で1行も出現しなかった列をファイル単位で
    #   1回だけ警告する。
    list_picked_sources = [
        pick_config.source for pick_config in config.pick
    ]
    dict_unpicked: dict[str, set[str]] = {}
    try:
        for input_file in input_files:
            if not os.path.exists(input_file):
                raise FileNotFoundError(f'File not found: {input_file}')
            base_name = os.path.basename(input_file)
            loader = get_loader(
                input_file,
                no_header=no_header,
                progress=progress,
                sheet=sheet,
                all_sheets=all_sheets,
                limit=limit,
                encoding=encoding,
            )
            # NOTE: ファイルごとに「1行も出現しなかった picked 列」を集める
            set_unfound_picked_sources = set(list_picked_sources)
            num_rows_in_file = 0
            for index, row in enumerate(loader):
                if input_columns is None:
                    # NOTE: 見出しの無い Excel では、列名が整数になる
                    input_columns = [str(column) for column in row.keys()]
                file_row_index = f'{input_file}:{index}'
                if file_row_index in set_ignore_file_rows:
                    set_matched_ignore_file_rows.add(file_row_index)
                    continue
                short_file_row_index = f'{base_name}:{index}'
                if short_file_row_index in set_ignore_file_rows:
                    set_matched_ignore_file_rows.add(short_file_row_index)
                    continue
                # NOTE:
                #   入力値の記録には、ローダーが付与した由来情報 (__sheet__ など) を
                #   含めない。clone() では staging ごと複製されてしまい、
                #   __input__ や __values__ にシート名が混入する。
                orig_row = Row()
                for column in row.keys():
                    orig_row[column] = row[column]
                # NOTE:
                #   既に由来情報を持つ行は上書きしない (中間ファイルを何段経由しても
                #   最初の入力ファイルの何行目かを保つため)。
                #   判定には __file__ の有無を用いる。__staging__ 全体の有無で見ると、
                #   ローダーが付与した __sheet__ だけで由来情報が設定されなくなる。
                if FILE_FIELD not in row.staging:
                    row.staging[FILE_FIELD] = input_file
                    row.staging[FILE_ROW_INDEX_FIELD] = file_row_index
                    row.staging[ROW_INDEX_FIELD] = index
                    row.staging[INPUT_FIELD] = orig_row.nested
                    if loader.extension in ['.csv', '.tsv', '.xls', '.xlsx'] and not no_header:
                        for key_index, (key, value) in enumerate(orig_row.flat.items()):
                            row.staging[f'{INPUT_FIELD}.__values__.{key_index}'] = value
                if config.actions:
                    try:
                        new_row = do_actions(global_status, row, config.actions)
                        if new_row is None:
                            if not output_debug:
                                row.pop_staging()
                            if verbose:
                                console.log('filtered out: ', row.flat)
                            if writer_filtered_out:
                                # NOTE:
                                #   以前は row.flat (単なる OrderedDict) を
                                #   追加していたため、書き出し時に Writer が
                                #   期待する Row の属性が無く AttributeError に
                                #   なっていた。Row のまま渡す。
                                writer_filtered_out.push_row(row)
                            continue
                        row = new_row
                    except Exception as e:
                        if verbose:
                            #console.log('error in row index: ', index)
                            logger.error('error in row index: %s', index)
                        raise e
                if config.pick:
                    # NOTE:
                    #   remap と同じ row.search() で列の存否を調べる
                    #   (staging 側にしか無い列も拾える)。
                    #   全て見つかった後は set が空になるため、走査は止まる。
                    if set_unfound_picked_sources:
                        for picked_source in list(set_unfound_picked_sources):
                            _, found = row.search(picked_source)
                            if found:
                                set_unfound_picked_sources.discard(picked_source)
                    row = remap_columns(row, config.pick)
                if writer is None:
                    if sys.stdout.isatty():
                        if num_stacked_rows == 0:
                            console.print(
                                Panel(
                                    row.nested,
                                    title='First Row',
                                )
                            )
                if not output_debug:
                    row.pop_staging()
                if writer:
                    try:
                        writer.push_row(row)
                    except ValueError as e:
                        # NOTE:
                        #   writer のメッセージには行の出自が無いため、異常データの特定に
                        #   一手間必要だった。ここでなら入力ファイルと
                        #   行番号が分かるので、メッセージに付け足す。
                        #   (JSON のような全行溜め込み型の writer は
                        #   close 時に書き出すため対象外)
                        raise ValueError(
                            f'{e} (while writing input row {index + 1} '
                            f'of {input_file})'
                        ) from e
                else:
                    pass
                num_stacked_rows += 1
                num_rows_in_file += 1
            if input_columns is None:
                input_columns = loader.columns
            # NOTE:
            #   このファイルで1行も出現しなかった picked 列を記録する。
            #   空入力 (行が1件も無い) の場合は全ての picked 列がここに残るが、
            #   出力も空なので警告しない。
            if config.pick and num_rows_in_file > 0 and set_unfound_picked_sources:
                dict_unpicked[input_file] = set_unfound_picked_sources
        console.log('total processed input rows: ', num_stacked_rows)
        if dict_unpicked and not no_warnings:
            for unpicked_input_file, unfound in dict_unpicked.items():
                # NOTE:
                #   以前は存在しない picked 列 (タイポ) が黙って無視され、
                #   出力の列が静かに欠けていた。
                console.log(
                    f'[yellow]warning: --pick column(s) {escape(str(sorted(unfound)))} '
                    f'were not found in any row of {escape(str(unpicked_input_file))} '
                    f'and were omitted from the output.[/yellow]'
                )
        set_unmatched_ignore_file_rows = set_ignore_file_rows - set_matched_ignore_file_rows
        if set_unmatched_ignore_file_rows and not no_warnings:
            # NOTE:
            #   以前は一致しない --ignore 指定 (ファイル名や行番号のタイポ) が
            #   黙って無視され、除外したつもりの行が納品物に残っていた。
            console.log(
                f'[yellow]warning: {len(set_unmatched_ignore_file_rows)} '
                f'--ignore entries matched no row and were not applied: '
                f'{escape(str(sorted(set_unmatched_ignore_file_rows)))}[/yellow]'
            )
        if writer and num_stacked_rows == 0:
            # NOTE:
            #   全行が除外されると、CSV が見出しの無い 0 バイトになり、
            #   後続の処理が列を見つけられずに落ちていた。
            writer.write_header_only(
                get_header_columns(input_columns or [], config)
            )
        if writer_filtered_out:
            # NOTE:
            #   除外行が 0 件でも空のファイルを出力する。
            #   以前は行が 1 件も除外されないとファイル自体を作らなかったため、
            #   ファイルの存在を前提にする後続のパイプラインが
            #   「除外が多かった日にだけ落ちる」不安定な挙動になっていた。
            console.log(
                'saving filtered out to: ', escape(str(output_file_filtered_out)),
            )
        close_writers([writer, writer_filtered_out])
    except BaseException:
        # NOTE:
        #   途中までの行だけの出力を残さず、既存の出力先も変えない。
        #   入力のパスを間違えただけで、前回の出力が空になっていた。
        abort_writers([writer, writer_filtered_out])
        raise
    progress.stop()
