import contextlib
import re
import zipfile

from typing import (
    Any,
    Generator,
)

import numpy as np
import pandas as pd

import openpyxl

from openpyxl.utils.exceptions import IllegalCharacterError

from rich.console import Console
from rich.markup import escape

from .... logging import logger

from ... constants import SHEET_FIELD
from ... progress import Progress

from . manage_loaders import (
    Row,
    register_loader,
)
from . manage_writers import (
    BaseWriter,
    register_writer,
)

# Excel の1セルに入る文字数の上限
MAX_CELL_LENGTH = 32767

# Excel の数値が正確に保てる桁数の上限
MAX_NUMBER_DIGITS = 15

def to_cell_value(value: Any) -> Any:
    '''
    Excel の数値では末尾の桁が変わってしまう整数を、文字列にする。

    Args:
        value: セルに書く値。

    Returns:
        書き込みに用いる値。
    '''
    if isinstance(value, int) and abs(value) >= 10 ** MAX_NUMBER_DIGITS:
        return str(value)
    return value

@contextlib.contextmanager
def reading_excel(input_file: str) -> Generator[None, None, None]:
    '''
    Excel の読み込み中の例外を、ファイル名を付けた ValueError にする。

    NOTE:
        壊れ方によって、zipfile・zlib・XML・xlrd などの例外がそのまま届く。
        種類を並べても漏れるため、ファイルの外の問題 (権限やメモリの不足、
        ライブラリが無い場合) 以外は、全て読めないファイルとして扱う。

    Args:
        input_file: Excel ファイルのパス。

    Raises:
        ValueError: ファイルを読めない場合。
    '''
    try:
        yield
    except zipfile.BadZipFile as e:
        raise ValueError(
            f'{input_file} is not a valid .xlsx file '
            f'(it may be damaged, encrypted, or in another format)'
        ) from e
    except Exception as e:
        # NOTE: openpyxl は、中身の不足も errno の無い OSError で知らせる
        if (
            isinstance(e, (MemoryError, ImportError))
            or getattr(e, 'errno', None) is not None
        ):
            raise
        raise ValueError(
            f'{input_file} could not be read as an Excel file '
            f'(it may be damaged): {type(e).__name__}: {e}'
        ) from e

def get_sheet_names(
    input_file: str,
) -> tuple[list[str], list[str]]:
    '''
    ブックに含まれるシート名と、そのうち可視のシート名を返す。

    Args:
        input_file: Excel ファイルのパス。

    Returns:
        (全シート名, 可視シート名) の組。
    '''
    if input_file.lower().endswith('.xlsx'):
        # NOTE: read_only にしないとブック全体をメモリに展開してしまう
        workbook = openpyxl.load_workbook(input_file, read_only=True)
        try:
            names = list(workbook.sheetnames)
            visible = [
                sheet.title for sheet in workbook.worksheets
                if sheet.sheet_state == 'visible'
            ]
        finally:
            workbook.close()
        return names, visible
    # NOTE:
    #   旧形式 (.xls) は openpyxl では開けないため pandas 経由で列挙する。
    #   シートの可視・不可視は取得できないため、全て可視として扱う。
    with pd.ExcelFile(input_file) as book:
        names = list(book.sheet_names)
    return names, names

def select_sheets(
    input_file: str,
    sheet: str | None,
    all_sheets: bool,
    console: Console,
    quiet: bool,
) -> list[str]:
    '''
    読み込む対象のシートを決定する。

    Args:
        input_file: Excel ファイルのパス。
        sheet: 明示的に指定されたシート名。
        all_sheets: 可視シートを全て読むかどうか。
        console: 警告の出力先。
        quiet: 警告を抑止するかどうか。

    Returns:
        読み込む対象のシート名のリスト。

    Raises:
        ValueError: 指定されたシートが存在しない、または可視シートが無い場合。
    '''
    with reading_excel(input_file):
        names, visible = get_sheet_names(input_file)
    logger.debug('sheet names: %s', names)
    if sheet is not None:
        if sheet not in names:
            raise ValueError(
                f'Sheet not found: {sheet!r} in {input_file}. '
                f'Available sheets: {names}'
            )
        return [sheet]
    candidates = visible or names
    if not candidates:
        raise ValueError(f'No visible sheet found: {input_file}')
    if all_sheets:
        return candidates
    if len(candidates) > 1 and not quiet:
        # NOTE:
        #   以前は複数シートがあっても最初の1枚だけを黙って読んでいたため、
        #   残りのシートのデータが何の表示も無く欠落していた。
        console.log(
            f'[yellow]warning: {escape(input_file)} has {len(candidates)} sheets; '
            f'reading only {escape(repr(candidates[0]))} '
            f'and skipping {escape(str(candidates[1:]))}. '
            f'Use --sheet to choose one, or --all-sheets to read them all.'
            f'[/yellow]'
        )
    return [candidates[0]]

def restore_duplicate_headers(
    columns: list[Any],
    input_file: str,
    sheet_name: str,
) -> list[Any]:
    '''
    pandas が重複した列名に付けた連番 ('id.1' など) を取り除く。

    NOTE:
        'id.1' は入れ子の列 (id の下の 1) と解釈されるため、そのままでは
        1つ目の id の値がオブジェクトに置き換わってしまう。

    Args:
        columns: pandas が返した列名。
        input_file: Excel ファイルのパス。
        sheet_name: シート名。

    Returns:
        シートに書かれているとおりの列名。
    '''
    bases = {}
    for index, column in enumerate(columns):
        matched = re.fullmatch(r'(.+)\.\d+', column, re.S) \
            if isinstance(column, str) else None
        if matched and matched.group(1) in map(str, columns[:index]):
            bases[index] = matched.group(1)
    if not bases:
        return columns
    # NOTE: 初めから 'id.1' という名前の列と区別するため、見出しの行を読み直す
    header = pd.read_excel(
        input_file, sheet_name=sheet_name, dtype=str, header=None, nrows=1,
        keep_default_na=False,
    ).iloc[0]
    return [
        bases[index] if index in bases and header.iloc[index] == bases[index]
        else column
        for index, column in enumerate(columns)
    ]

def load_workbook_rows(
    input_file: str,
    label: str,
    no_header: bool = False,
    console: Console | None = None,
    quiet: bool = False,
    progress: Progress | None = None,
    sheet: str | None = None,
    all_sheets: bool = False,
    **kwargs,
) -> Generator[Row, None, None]:
    '''
    Excel ブックの行を読み込む。

    Args:
        input_file: Excel ファイルのパス。
        label: ログ表示に用いる形式名。
        no_header: 先頭行をヘッダーとして扱わないかどうか。
        console: ログの出力先。
        quiet: ログと警告を抑止するかどうか。
        progress: 進捗表示に用いる Progress。
        sheet: 読み込むシート名。
        all_sheets: 可視シートを全て読むかどうか。

    Yields:
        1行分の Row。
    '''
    if console is None:
        console = progress.console if progress else Console()
    # NOTE: データの行が無い入力でも、見出しを呼び出し側へ伝える
    on_columns = kwargs.get('on_columns')
    if not quiet:
        console.log(f'Loading {label} data from: ', escape(input_file))
    target_sheets = select_sheets(
        input_file, sheet, all_sheets, console, quiet,
    )
    for sheet_name in target_sheets:
        if all_sheets and not quiet:
            console.log('reading sheet: ', escape(sheet_name))
        # NOTE:
        #   Excel で勝手に日時データなどに変換されてしまうことを防ぐため、
        #   全ての値を文字列として読み込む。
        with reading_excel(input_file):
            df = pd.read_excel(
                input_file,
                sheet_name=sheet_name,
                dtype=str,
                # NOTE:
                #   pandas の既定では 'NA'・'None'・'null'・'N/A' などの文字列も
                #   欠損とみなされ、国コードの NA (ナミビア) のような値が
                #   黙って消えていた。空のセルだけを欠損として扱う。
                keep_default_na=False,
                na_values=[''],
                header=None if no_header else 0,
            )
            if not no_header:
                df.columns = restore_duplicate_headers(
                    list(df.columns), input_file, sheet_name,
                )
        if not no_header and on_columns:
            on_columns([str(column) for column in df.columns])
        # NOTE: NaN を None に変換しておかないと厄介
        df = df.replace([np.nan], [None])
        for _, series in df.iterrows():
            # NOTE:
            #   見出しのセルが日付だと列名が datetime になり、JSON に
            #   書けずに落ちていた。値と同じく文字列として扱う。
            row = Row.from_dict({
                key if isinstance(key, (str, int, float)) else str(key): value
                for key, value in series.to_dict().items()
            })
            if all_sheets:
                # NOTE:
                #   複数シートをまとめて読む場合のみ、どのシート由来かを残す。
                #   単一シートの場合は出力を変えないため付与しない。
                row.staging[SHEET_FIELD] = sheet_name
            yield row

@register_loader('.xlsx')
def load_xlsx(
    input_file: str,
    **kwargs,
) -> Generator[Row, None, None]:
    '''Excel ブック (.xlsx) を読み込む。'''
    yield from load_workbook_rows(input_file, 'excel', **kwargs)

@register_loader('.xls')
def load_xls(
    input_file: str,
    **kwargs,
) -> Generator[Row, None, None]:
    '''
    旧形式の Excel ブック (.xls) を読み込む。

    書き出しには対応しない (旧形式を書ける現役のライブラリが存在しないため)。
    '''
    yield from load_workbook_rows(input_file, 'legacy excel', **kwargs)

@register_writer('.xlsx')
class ExcelWriter(BaseWriter):
    binary = True

    def __init__(
        self,
        target: str,
        **kwargs,
    ):
        super().__init__(target, **kwargs)
        self.header_only: list[str] | None = None

    def support_streaming(self):
        return False

    def write_header_only(self, columns: list[str]) -> None:
        # NOTE: 書き出しは close() でまとめて行うため、ここでは覚えるだけにする
        self.header_only = columns

    def _write_all_rows(
        self,
    ):
        # NOTE:
        #   空入力でも空のブックを出力する。
        #   以前は rows が空だと書き出し自体がスキップされ、
        #   出力ファイルが作られないまま終わっていた。
        # NOTE:
        #   dtype=object を指定しないと、欠損のある整数の列が float になる。
        df = pd.DataFrame(
            [
                {key: to_cell_value(value) for key, value in row.flat.items()}
                for row in self.rows or []
            ],
            columns=self.header_only,
            dtype=object,
        )
        self._warn_truncated_cells()
        self._open()
        try:
            with pd.ExcelWriter(self.fobj, engine='openpyxl') as book:
                df.to_excel(book, index=False)
                # NOTE:
                #   openpyxl は '=' で始まる文字列を数式に、'#N/A' などを
                #   エラー値にする。元の値が失われるため、文字列に戻す。
                for sheet in book.sheets.values():
                    for cells in sheet.iter_rows():
                        for cell in cells:
                            if cell.data_type in ('f', 'e'):
                                cell.data_type = 's'
        except IllegalCharacterError as e:
            raise ValueError(
                f'{self.target} cannot be written, because Excel cells '
                f'cannot hold control characters: {str(e)!r}'
            ) from e

    def _warn_truncated_cells(self):
        '''Excel の1セルの上限を超え、切り詰められる値があれば警告する。'''
        if self.quiet:
            return
        counts: dict[str, int] = {}
        for row in self.rows or []:
            for key, value in row.flat.items():
                if isinstance(value, (str, list)) and len(str(value)) > MAX_CELL_LENGTH:
                    counts[str(key)] = counts.get(str(key), 0) + 1
        for key, count in counts.items():
            self._get_console().log(
                f'[yellow]warning: {count} value(s) of column {escape(key)} '
                f'exceed the Excel limit of {MAX_CELL_LENGTH} characters '
                f'per cell and were truncated in {escape(self.target)}[/yellow]'
            )

