from typing import (
    IO,
    Generator,
)

import csv

from collections import OrderedDict

from rich.console import Console
from rich.markup import escape

from rich.text import Text

from . manage_loaders import (
    Row,
    register_loader,
    detect_text_encoding,
    skip_bom,
)
from . manage_writers import (
    BaseWriter,
    register_writer,
)

from ... progress import (
    Progress,
    track,
)

def raise_field_size_limit():
    '''
    csv モジュールの、1つの値の長さの上限 (既定で 131072 文字) を引き上げる。

    長い本文を持つ表を読めずに落ちていたため。
    '''
    # NOTE: C の long に収まる値しか渡せず、Windows では 32 ビットである
    limit = 2 ** 31 - 1
    if csv.field_size_limit() < limit:
        csv.field_size_limit(limit)

def _load_delimited(
    input_file: str,
    delimiter: str,
    label: str,
    progress: Progress | None = None,
    **kwargs,
) -> Generator[Row, None, None]:
    '''
    区切り文字で区切られたテキストファイルを1行ずつ読み込む。

    Args:
        input_file: 入力ファイルのパス。
        delimiter: 区切り文字 (CSV なら ',', TSV なら '\\t')。
        label: ログ表示に用いる形式名。
        progress: 進捗表示に用いる Progress。

    Yields:
        1行分の Row。
    '''
    no_header = kwargs.get('no_header', False)
    quiet = kwargs.get('quiet', False)
    # NOTE: データの行が無い入力でも、見出しを呼び出し側へ伝える
    on_columns = kwargs.get('on_columns')
    if progress is None:
        console = Console()
    else:
        console = progress.console
    # NOTE:
    #   encoding の明示指定が無い場合は utf-8-sig / cp932 / euc-jp を
    #   実際にデコードして試す自動判定に任せる (Shift-JIS の CSV を
    #   オプション無しで読めるようにするため)。
    #   明示指定時は候補をそれ1つに絞ることで厳格に扱う。
    encoding = kwargs.get('encoding')
    if encoding is None:
        encoding = detect_text_encoding(input_file, console=console, quiet=quiet)
    else:
        encoding = skip_bom(input_file, encoding)
    if not quiet:
        console.log(f'Loading {label} data from: ', escape(str(input_file)))
    def get_iter(reader):
        return track(
            reader,
            description='Loading rows...',
            disable=quiet,
            progress=progress,
        )
    # NOTE:
    #   csv モジュールの仕様上、ファイルは newline='' で開く必要がある。
    #   これを怠ると、引用符で囲まれたフィールド内の改行が壊れる。
    #   また、以前はファイルを開いたまま閉じていなかった。
    raise_field_size_limit()
    with open(input_file, 'r', encoding=encoding, newline='') as f:
        reader = csv.reader(f, delimiter=delimiter)
        # NOTE:
        #   空行 (末尾の空行を含む) はデータを運ばないため、JSONL と同じく
        #   読み飛ばして、読み終えた後に行番号を警告する。以前は列数が
        #   合わない行とみなされ、変換全体が止まっていた。
        #   空白やカンマだけの行は、空行とはみなさない。
        skipped_lines: list[int] = []
        if no_header:
            for row in get_iter(reader):
                if not row:
                    skipped_lines.append(reader.line_num)
                    continue
                d = OrderedDict()
                for j, field in enumerate(row):
                    d[f'{j}'] = field
                yield Row.from_dict(d)
        else:
            header: list[str] | None = None
            for i, row in enumerate(get_iter(reader)):
                if not row:
                    skipped_lines.append(reader.line_num)
                    continue
                if header is None:
                    header = row
                    if on_columns:
                        on_columns(header)
                    continue
                # NOTE:
                #   ヘッダーと列数が一致しない行は、異常データの可能性が高い。
                #   多い場合は IndexError で落ちていたうえ文脈が無く、
                #   少ない場合は列が黙って欠落していたため、
                #   どちらも行番号と列数を明示したエラーにする。
                if len(row) != len(header):
                    raise ValueError(
                        f'{label} row {i + 1} of {input_file} has '
                        f'{len(row)} fields, but the header has '
                        f'{len(header)} columns'
                    )
                d = OrderedDict()
                for j, field in enumerate(row):
                    d[header[j]] = field
                yield Row.from_dict(d)
        if skipped_lines and not quiet:
            detail = ''
            if len(skipped_lines) <= 10:
                detail = f' (line {", ".join(map(str, skipped_lines))})'
            console.log(
                f'[yellow]warning: {len(skipped_lines)} blank line(s) '
                f'were skipped in {escape(str(input_file))}{detail}[/yellow]'
            )

@register_loader('.csv')
def load_csv(
    input_file: str,
    progress: Progress | None = None,
    **kwargs,
) -> Generator[Row, None, None]:
    '''CSV ファイルを読み込む。'''
    yield from _load_delimited(
        input_file, ',', 'CSV', progress=progress, **kwargs,
    )

@register_loader('.tsv')
def load_tsv(
    input_file: str,
    progress: Progress | None = None,
    **kwargs,
) -> Generator[Row, None, None]:
    '''TSV ファイルを読み込む。'''
    yield from _load_delimited(
        input_file, '\t', 'TSV', progress=progress, **kwargs,
    )

@register_writer('.csv')
class CsvWriter(BaseWriter):
    # NOTE: csv モジュールの仕様上、書き込み先も newline='' で開く必要がある
    newline = ''
    delimiter = ','

    def __init__(
        self,
        output_file: str,
        **kwargs,
    ):
        self.writer: csv.DictWriter | None = None
        self.columns: list[str] = []
        self.known_columns: set[str] = set()
        self.num_first_columns: int = 0
        super().__init__(
            output_file,
            **kwargs,
        )

    def support_streaming(self):
        return True

    def write_header_only(self, columns: list[str]) -> None:
        if columns and self.fobj:
            csv.writer(self.fobj, delimiter=self.delimiter).writerow(columns)

    def _write_row(self, row: Row):
        if not self.fobj:
            self._open()
            assert self.fobj is not None
        if self.writer is None:
            # NOTE: 最初の行を取得するまでヘッダーを決定できない
            self._add_columns(row.flat.keys())
            self.num_first_columns = len(self.columns)
            self.writer = csv.DictWriter(
                self.fobj,
                fieldnames=self.columns,
                delimiter=self.delimiter,
            )
            self.writer.writeheader()
        elif not self.known_columns.issuperset(row.flat):
            # NOTE:
            #   最初の行に無い列は、見出しの末尾に足す。行を溜めずに
            #   書くため、見出しは全ての行を書いた後に直す (_finish)。
            #   出力先に直接書いている場合は、書き直せないのでエラーにする。
            if self.output is None or self.output.temp_path is None:
                raise ValueError(
                    f'column(s) {sorted(set(row.flat) - self.known_columns)} '
                    f'are not in the first row, and the header of '
                    f'{self.target} cannot be changed after it is written'
                )
            self._add_columns(row.flat.keys())
        self.writer.writerow(row.flat)

    def _add_columns(self, columns) -> None:
        # NOTE: DictWriter と共有しているリストなので、作り直さずに足す
        self.columns.extend(
            column for column in columns if column not in self.known_columns
        )
        self.known_columns.update(columns)

    def _get_column_rank(self, column: str) -> int:
        order = self.column_order or []
        for index, ordered in enumerate(order):
            if column == ordered or column.startswith(f'{ordered}.'):
                return index
        return len(order)

    def _finish(self) -> None:
        added = self.columns[self.num_first_columns:]
        if not added or self.output is None:
            return
        # NOTE:
        #   書き出した行は、その時点の列までしか持たない。1行ずつ読み直して、
        #   足りない列を空で補う。行をメモリに溜めることはない。
        ordered = sorted(self.columns, key=self._get_column_rank)
        positions = [self.columns.index(column) for column in ordered]
        def copy(source: IO, target: IO) -> None:
            raise_field_size_limit()
            writer = csv.writer(target, delimiter=self.delimiter)
            writer.writerow(ordered)
            reader = csv.reader(source, delimiter=self.delimiter)
            next(reader)
            for fields in reader:
                writer.writerow([
                    fields[position] if position < len(fields) else ''
                    for position in positions
                ])
        self.output.rewrite(copy)
        # NOTE: --pick で指定した列は、あることが分かっているので警告しない
        unexpected = [
            column for column in added
            if self._get_column_rank(column) == len(self.column_order or [])
        ]
        if unexpected and not self.quiet:
            self._get_console().log(Text(
                f'warning: column(s) {unexpected} were not in the first row '
                f'and were added to the end of the header of {self.target}',
                style='yellow',
            ))

    def _write_all_rows(self):
        if self.rows:
            for row in self.rows:
                self._write_row(row)

@register_writer('.tsv')
class TsvWriter(CsvWriter):
    delimiter = '\t'
