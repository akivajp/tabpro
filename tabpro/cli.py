#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import os
import re
import signal
import sqlite3
import sys

from typing import Callable

import yaml

from . logging import logger

from . import __version__

class Terminated(BaseException):
    '''SIGTERM を受け取ったときに送出される。'''

def raise_terminated(signum, frame) -> None:
    '''SIGTERM を例外に変え、書きかけの一時ファイルを消す後始末を通す。'''
    # NOTE: 後始末の途中で再び届いたら、すぐに終われるようにする
    signal.signal(signum, signal.SIG_DFL)
    raise Terminated

def parse_and_run(
    parser: argparse.ArgumentParser,
):
    # NOTE:
    #   validate コマンドが持つ終了コード契約 (成功=0 / 違反=1 /
    #   実行不能=2) の「実行不能=2」を、他のコマンドにも適用する。
    #   存在しないファイルや壊れた入力など、よくある実行時エラーを
    #   生トレースバックの代わりに1行のメッセージで伝える。
    #   --verbose または DEBUG 環境変数がある場合は、調査のために
    #   トレースバックをそのまま表示する (挙動は無変更)。
    verbose = False
    try:
        if os.environ.get('DEBUG', '').lower() in ['1', 'true', 'yes', 'on']:
            logger.setLevel('DEBUG')
        args = parser.parse_args()
        if args.verbose:
            logger.setLevel('DEBUG')
            verbose = True
        logger.debug('args: %s', args)
        if args.handler:
            from . core.progress import stop_active_progresses
            # NOTE: 呼び出し元が無視するように決めている場合は、それに従う
            handles_sigterm = signal.getsignal(signal.SIGTERM) == signal.SIG_DFL
            if handles_sigterm:
                signal.signal(signal.SIGTERM, raise_terminated)
            try:
                args.handler(args)
            finally:
                stop_active_progresses()
                if handles_sigterm:
                    signal.signal(signal.SIGTERM, signal.SIG_DFL)
            # NOTE: パイプの先が閉じていれば、終了処理の前にここで検出する
            sys.stdout.flush()
        else:
            parser.print_help()
            sys.exit(1)
    except KeyboardInterrupt:
        # NOTE: 利用者が止めたので、トレースバックは出さない (128 + SIGINT)
        print('interrupted', file=sys.stderr)
        sys.exit(130)
    except Terminated:
        print('terminated', file=sys.stderr)
        sys.exit(143)
    except BrokenPipeError:
        # NOTE:
        #   head などが先に終わった場合。利用者の誤りではないため、何も
        #   表示しない。終了処理での書き出しが再び失敗しないよう、
        #   標準出力を捨てる (Python の公式文書にある方法)。
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        sys.exit(1)
    except (
        # NOTE:
        #   FileNotFoundError のほか、権限の不足や空き容量の不足も含む。
        #   捕まえないと終了コードが 1 になり、validate では
        #   「違反があった」と区別できない。
        OSError,
        # NOTE: フィルターやスキーマの正規表現の誤り
        re.error,
        sqlite3.Error,
        # NOTE: LookupError は KeyError (存在しない列など) と
        #   unknown encoding (誤った --encoding 指定) の両方を含む
        LookupError,
        ValueError,
        UnicodeDecodeError,
        # NOTE: 設定ファイルの YAML 構文エラー (ValueError の継承外)
        yaml.YAMLError,
        # NOTE: 入れ子の深すぎる入力や設定ファイル
        RecursionError,
    ) as e:
        if verbose or os.environ.get('DEBUG', '').lower() in ['1', 'true', 'yes', 'on']:
            raise
        message = str(e)
        if isinstance(e, UnicodeDecodeError):
            # NOTE:
            #   自動判定 (utf-8-sig / cp932 / euc-jp) でも読めない、
            #   または明示指定したエンコーディングが違う場合に、
            #   解決方法を伝える。
            message += (
                ' (the input file may not be UTF-8; '
                'try --encoding with the correct encoding, e.g. cp932)'
            )
        print(f'error: {message}', file=sys.stderr)
        sys.exit(2)

def setup_command(
    subparsers: argparse._SubParsersAction | None,
    setup_parser: Callable[[argparse.ArgumentParser], None],
    command_name: str,
    description: str,
):
    if subparsers is None:
        command_parser = argparse.ArgumentParser(
            description=description
        )
    else:
        command_parser = subparsers.add_parser(command_name, help=description)
    setup_common_args(command_parser)
    setup_parser(command_parser)
    if subparsers is None:
        parse_and_run(command_parser)

def command_aggregate_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.aggregate_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'aggregate',
        'Aggregate tables.',
    )

def command_compare_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.compare_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'compare',
        'Compare tables.',
    )

def command_convert_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.convert_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'convert',
        'Convert a table to a different format.',
    )

def command_merge_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.merge_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'merge',
        'Merge tables.',
    )

def command_sort_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.sort_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'sort',
        'Sort tables.',
    )

def command_validate_tables(
    subparsers: argparse._SubParsersAction | None = None,
):
    from . commands.validate_tables import setup_parser
    setup_command(
        subparsers,
        setup_parser,
        'validate',
        'Validate tables against a schema.',
    )

def setup_common_args(
    parser: argparse.ArgumentParser,
):
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
    )
    # NOTE:
    #   以前は parse_args の前に sys.argv を直接走査して
    #   '--version' / '-V' を含んでいたら即終了させていた。
    #   argparse 標準の version アクションに任せることで、
    #   サブコマンドのパーサでも同じ挙動になる。
    parser.add_argument(
        '--version', '-V',
        action='version',
        version=f'tabpro v{__version__}',
    )

def main():
    parser = argparse.ArgumentParser(description='Table Data Converter')
    setup_common_args(parser)
    parser.set_defaults(handler=None)
    subparsers = parser.add_subparsers(title='command')

    command_aggregate_tables(subparsers)
    command_compare_tables(subparsers)
    command_convert_tables(subparsers)
    command_merge_tables(subparsers)
    command_sort_tables(subparsers)
    command_validate_tables(subparsers)

    parse_and_run(parser)

if __name__ == '__main__':
    main()
