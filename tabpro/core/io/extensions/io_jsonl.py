import json

from rich.console import Console
from rich.markup import escape

from . manage_loaders import (
    Row,
    register_loader,
    detect_text_encoding,
    skip_bom,
    to_row,
)
from . manage_writers import (
    BaseWriter,
    register_writer,
)

from ... progress import (
    Progress,
)

from . io_json import (
    loads_json,
    raise_if_not_object,
    to_json_value,
)

@register_loader('.jsonl')
def load_jsonl(
    input_file: str,
    progress: Progress | None = None,
    limit: int | None = None,
    **kwargs,
):
    orig_progress = progress
    quiet = kwargs.get('quiet', False)
    # NOTE:
    #   encoding の明示指定が無い場合は CSV/TSV と同じ自動判定に任せる
    #   (utf-8-sig は BOM 無しの UTF-8 も読める)。明示指定時は厳格に扱う。
    encoding = kwargs.get('encoding')
    if encoding is None:
        encoding = detect_text_encoding(
            input_file,
            console=progress.console if progress else Console(),
            quiet=quiet,
        )
    else:
        encoding = skip_bom(input_file, encoding)
    if progress is None:
        progress = Progress()
        progress.start()
    open_task_id = None
    if not quiet:
        progress.console.log('Loading from: ', escape(str(input_file)))
        description = 'Reading JSONL file'
        open_task_id = progress.add_task(
            description = description,
        )
        def fn_open(file, *args, **kwargs):
            return progress.open(
                file,
                *args,
                task_id = open_task_id,
                **kwargs,
            )
    else:
        fn_open = open
    if not quiet:
        count_task_id = progress.add_task(
            description = 'Loaded JSON rows',
            total = limit,
            disable = quiet,
        )
    with fn_open(input_file, 'r', encoding=encoding) as f:
        # NOTE:
        #   空行 (空白のみの行を含む) はデータを運ばないため、
        #   以前は json のパースエラーで変換全体が止まっていた。
        #   スキップして続行し、行番号を記録して読み込み完了後に警告する。
        list_skipped_blank_line_indices: list[int] = []
        for i, line in enumerate(f):
            # NOTE: 空行は行数に含めない (--limit は読み込む行の数であるため)
            if limit and i - len(list_skipped_blank_line_indices) >= limit:
                break
            if not line.strip():
                list_skipped_blank_line_indices.append(i + 1)
                continue
            try:
                row = loads_json(line)
            except json.JSONDecodeError as e:
                # NOTE:
                #   1行ずつ解釈しているため、元のメッセージの行番号は
                #   ファイルの行番号ではない。前の行の数だけ改行を補い、
                #   ファイルの中での場所が示されるようにする。
                raise json.JSONDecodeError(
                    f'{e.msg} in {input_file}', '\n' * i + e.doc, i + e.pos,
                ) from e
            except RecursionError as e:
                raise ValueError(
                    f'JSON is nested too deeply: line {i + 1} of {input_file}'
                ) from e
            where = f'line {i + 1} of {input_file}'
            raise_if_not_object(row, where)
            if not quiet:
                progress.update(count_task_id, advance=1)
            yield to_row(row, where)
        f.close()
        if open_task_id is not None:
            progress.stop_task(open_task_id)
        if not quiet:
            progress.stop_task(count_task_id)
        if list_skipped_blank_line_indices:
            # NOTE:
            #   異常データの検知が目的のため、黙って捨てずに
            #   何行スキップしたかを報告する。行数が少なければ
            #   行番号も併記する (1始まり)。
            detail = ''
            if len(list_skipped_blank_line_indices) <= 10:
                shown = ', '.join(
                    str(index) for index in list_skipped_blank_line_indices
                )
                detail = f' (line {shown})'
            progress.console.log(
                f'[yellow]warning: {len(list_skipped_blank_line_indices)} '
                f'blank line(s) were skipped in '
                f'{escape(str(input_file))}{detail}[/yellow]'
            )
    if orig_progress is None:
        progress.stop()

@register_writer('.jsonl')
class JsonLinesWriter(BaseWriter):
    def __init__(
        self,
        output_file: str,
        **kwargs,
    ):
        super().__init__(output_file, **kwargs)

    def support_streaming(self):
        return True

    def _write_row(self, row: Row):
        if not self.fobj:
            self._open()
            assert self.fobj is not None
        self.fobj.write(json.dumps(
            row.nested, ensure_ascii=False, default=to_json_value,
        ))
        self.fobj.write('\n')

    def _write_all_rows(self):
        if self.rows:
            for row in self.rows:
                self._write_row(row)
