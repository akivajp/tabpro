from typing import (
    Generator,
)

import csv

from collections import OrderedDict

from rich.console import Console
from rich.markup import escape

from . manage_loaders import (
    Row,
    register_loader,
    detect_text_encoding,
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
    if not quiet:
        console.log(f'Loading {label} data from: ', input_file)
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
                f'were skipped in {escape(input_file)}{detail}[/yellow]'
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
        super().__init__(
            output_file,
            **kwargs,
        )

    def support_streaming(self):
        return True

    def _write_row(self, row: Row):
        if not self.fobj:
            self._open()
            assert self.fobj is not None
        if self.writer is None:
            # NOTE: 最初の行を取得するまでヘッダーを決定できない
            self.writer = csv.DictWriter(
                self.fobj,
                fieldnames=row.flat.keys(),
                delimiter=self.delimiter,
            )
            self.writer.writeheader()
        self.writer.writerow(row.flat)

    def _write_all_rows(self):
        if self.rows:
            for row in self.rows:
                self._write_row(row)

@register_writer('.tsv')
class TsvWriter(CsvWriter):
    delimiter = '\t'
