'''
Base class for writing data to a file.
'''

import os
import secrets
import shutil

from typing import (
    IO,
    Callable,
)

import pandas as pd
from rich.console import Console
from rich.markup import escape

from ..classes.row import Row

from ..progress import (
    Progress,
    TaskID,
)


class ReplacingFile:
    '''
    書き終えてから出力先を置き換えるファイル。

    出力先と同じディレクトリの一時ファイルに書き、commit() で置き換える。
    出力先を直接開くと、処理の途中で失敗したときに、
    既にあった出力ファイルの中身が失われるため。

    NOTE:
        置き換えられない出力先 (デバイスなどの特殊ファイル、
        ハードリンクされたファイル、他人が所有するファイル、
        新しいファイルを作れないディレクトリ) には、直接書き込む。
    '''
    def __init__(
        self,
        target: str,
        mode: str = 'w',
        **kwargs,
    ):
        # NOTE: シンボリックリンク自体は残し、リンク先を置き換える
        self.path = os.path.realpath(target)
        self.temp_path: str | None = None
        self.open_options = kwargs
        fobj: IO | None = None
        if self._is_replaceable():
            temp_path = self._make_temp_path()
            try:
                fobj = open(temp_path, mode.replace('w', 'x'), **kwargs)
                self.temp_path = temp_path
            except OSError:
                # NOTE: 直接開き直し、開けなければ本来の出力先のエラーを伝える
                pass
        if fobj is None:
            fobj = open(target, mode, **kwargs)
        self.fobj: IO = fobj

    def _make_temp_path(self) -> str:
        return os.path.join(
            os.path.dirname(self.path),
            f'.{os.path.basename(self.path)}.{secrets.token_hex(4)}.tmp',
        )

    def rewrite(self, copy: Callable[[IO, IO], None]) -> None:
        '''
        書き終えた一時ファイルの中身を、commit() の前に書き直す。

        一時ファイルに書いている場合 (temp_path がある場合) だけ使える。

        Args:
            copy: 書き直す前と後のファイルを受け取り、中身を写す関数。
        '''
        assert self.temp_path is not None
        self.fobj.close()
        new_path = self._make_temp_path()
        try:
            with (
                open(self.temp_path, 'r', **self.open_options) as source,
                open(new_path, 'x', **self.open_options) as target,
            ):
                copy(source, target)
            os.replace(new_path, self.temp_path)
        except BaseException:
            if os.path.exists(new_path):
                os.remove(new_path)
            raise

    def _is_replaceable(self) -> bool:
        '''出力先を別のファイルで置き換えてよいかを判定する。'''
        if not os.path.exists(self.path):
            return True
        if not os.path.isfile(self.path):
            return False
        # NOTE: 書き込みを禁じられたファイルを置き換えてしまわないよう、先に開いてみる
        with open(self.path, 'r+b'):
            pass
        status = os.stat(self.path)
        if status.st_nlink > 1:
            return False
        return not hasattr(os, 'geteuid') or status.st_uid == os.geteuid()

    def commit(self) -> None:
        '''書き込みを終え、出力先を置き換える。'''
        try:
            self.fobj.close()
            if self.temp_path is not None:
                if not (self._copy_attributes() and self._replace()):
                    self._overwrite()
                self.temp_path = None
        except BaseException:
            self.discard()
            raise

    def _copy_attributes(self) -> bool:
        '''
        置き換える前のファイルのグループ・権限・拡張属性を、一時ファイルへ写す。

        NOTE:
            写さないと、共有ディレクトリのファイルが自分のグループのものに
            変わり、ACL (Linux では拡張属性) も消えて、ほかの人が
            開けなくなる。直接書いていたときは、どちらも保たれていた。

        Returns:
            写せたか、写すものが無ければ True。
        '''
        assert self.temp_path is not None
        if not os.path.exists(self.path):
            return True
        try:
            status = os.stat(self.path)
            if hasattr(os, 'chown') and os.stat(self.temp_path).st_gid != status.st_gid:
                os.chown(self.temp_path, -1, status.st_gid)
            shutil.copystat(self.path, self.temp_path)
            # NOTE: 更新日時まで写されるため、書き込んだ時刻に戻す
            os.utime(self.temp_path)
        except OSError:
            return False
        return True

    def _replace(self) -> bool:
        '''出力先を一時ファイルで置き換え、できたかどうかを返す。'''
        assert self.temp_path is not None
        try:
            os.replace(self.temp_path, self.path)
        except OSError:
            # NOTE:
            #   コンテナにファイル単位でマウントされた出力先は、書き込めるが
            #   置き換えられない (EBUSY)。書き込めない場合は、続く
            #   _overwrite() が本来のエラーを伝える。
            return False
        return True

    def _overwrite(self) -> None:
        '''置き換えずに、一時ファイルの内容を出力先へ書き写す。'''
        assert self.temp_path is not None
        with open(self.temp_path, 'rb') as source, open(self.path, 'wb') as target:
            shutil.copyfileobj(source, target)
        os.remove(self.temp_path)

    def discard(self) -> None:
        '''書きかけの内容を捨てる。出力先は元のまま残る。'''
        try:
            self.fobj.close()
        except OSError:
            # NOTE: 空き容量の不足などで閉じられなくても、一時ファイルは消す
            pass
        if self.temp_path is not None:
            if os.path.exists(self.temp_path):
                os.remove(self.temp_path)
            self.temp_path = None


class BaseWriter:
    # NOTE:
    #   csv モジュールは書き込み先を newline='' で開くことを要求するため、
    #   サブクラスから上書きできるようにしている。
    newline: str | None = None
    # NOTE: Excel のようなバイナリ形式では True にする
    binary: bool = False

    def __init__(
        self,
        target: str,
        streaming: bool = True,
        quiet: bool = False,
        encoding: str = 'utf-8',
        skip_header: bool = False,
        progress: Progress | None = None,
    ):
        self.target = target
        self.streaming = streaming
        self.quiet = quiet
        self.encoding = encoding
        self.skip_header = skip_header
        # NOTE:
        #   ストリーミング書き込みでは行を貯めない。
        #   以前は書き出し済みの行も self.rows に積み続けていたため、
        #   出力サイズに比例してメモリを消費していた。
        #   全件を一度に必要とする形式 (JSON / Excel) でのみ保持する。
        self.rows: list[Row] | None = None
        self.num_rows: int = 0
        self.fobj: IO | None = None
        self.output: ReplacingFile | None = None
        self.prepared: bool = False
        self.finished: bool = False
        self.progress: Progress | None = progress
        self.task_id: TaskID | None = None
        # NOTE: 見出しに並べる列の順。指定が無ければ、現れた順にする
        self.column_order: list[str] | None = None
        if not self.support_streaming():
            self.streaming = False
        if self.streaming:
            self._open()

    def _open(self):
        if self.fobj:
            return
        if self.binary:
            self.output = ReplacingFile(self.target, 'wb')
        else:
            self.output = ReplacingFile(
                self.target, 'w', encoding=self.encoding, newline=self.newline,
            )
        self.fobj = self.output.fobj
        if self.streaming:
            if self.progress:
                if self.task_id is None:
                    console = self._get_console()
                    console.log('Writing into: ', escape(str(self.target)))
                    self.task_id = self.progress.add_task(
                        'Writing rows...',
                    )

    def support_streaming(self):
        return False

    def push_row(self, row: Row | pd.Series):
        if isinstance(row, pd.Series):
            new_row = Row()
            for key in row.keys():
                new_row[key] = row[key]
            row = new_row
        self.num_rows += 1
        if self.streaming:
            self._write_row(row)
            if self.progress and self.task_id is not None:
                self.progress.update(self.task_id, advance=1)
            return
        if self.rows is None:
            self.rows = []
        self.rows.append(row)

    def push_rows(self, rows: list[Row] | pd.DataFrame):
        if isinstance(rows, pd.DataFrame):
            for _, row in rows.iterrows():
                self.push_row(row)
        else:
            for row in rows:
                self.push_row(row)

    def write_header_only(self, columns: list[str]) -> None:
        '''
        1行も書かずに終わる場合に、見出しだけを書く。

        見出しを持たない形式 (JSON など) では何もしない。

        Args:
            columns: 見出しにする列名。
        '''

    def _get_console(self):
        if self.progress:
            return self.progress.console
        else:
            return Console()

    def _write_row(self, row: Row):
        raise NotImplementedError
    
    def _write_all_rows(self):
        raise NotImplementedError

    def _finish(self) -> None:
        '''全ての行を書いた後、出力先を置き換える前に行う処理。'''

    def prepare(self) -> None:
        '''
        出力先を置き換える直前まで、書き出しを済ませる。

        複数の出力を close_writers() でまとめて確定するためのもので、
        失敗した場合は書き出しを取りやめる。
        '''
        if self.finished or self.prepared:
            return
        # NOTE:
        #   rows が空リスト (または1行も追加されなかった None) の場合も
        #   書き出しを行う。真偽判定にすると空入力で _write_all_rows が
        #   呼ばれず、出力ファイル自体が作られないまま終わっていた。
        try:
            if not self.streaming:
                if self.rows is None:
                    self.rows = []
                if not self.quiet:
                    console = self._get_console()
                    console.log(
                        f'writing {len(self.rows)} rows into: ',
                        escape(str(self.target)),
                    )
                self._write_all_rows()
            self._finish()
        except BaseException:
            self.abort()
            raise
        self.prepared = True

    def close(self):
        if self.finished:
            return
        self.prepare()
        self.finished = True
        self.fobj = None
        if self.output:
            self.output.commit()
        return

    def abort(self):
        '''
        書き出しを取りやめる。書きかけの内容は捨て、既存の出力先は変えない。

        NOTE:
            取りやめずに放置すると、__del__ から close() が呼ばれ、
            途中までの行だけの出力が完成品のように残ってしまう。
        '''
        if self.finished:
            return
        self.finished = True
        self.fobj = None
        if self.output:
            self.output.discard()
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_value, traceback):
        if exc_type is not None:
            self.abort()
        else:
            self.close()
        return False
    
    def __del__(self):
        self.close()
        return

def abort_writers(writers: list[BaseWriter | None]) -> None:
    '''
    複数の出力の書き出しを、全て取りやめる。

    Args:
        writers: 対象の writer。None の項目は無視する。
    '''
    for writer in writers:
        if writer:
            writer.abort()

def close_writers(writers: list[BaseWriter | None]) -> None:
    '''
    複数の出力を、全て書き終えてからまとめて確定する。

    NOTE:
        1つずつ閉じると、ある出力の書き出しに失敗したときに、
        ほかの出力だけが新しい内容に置き換わってしまう。

    Args:
        writers: 対象の writer。None の項目は無視する。
    '''
    opened = [writer for writer in writers if writer]
    for writer in opened:
        writer.prepare()
    for writer in opened:
        writer.close()
