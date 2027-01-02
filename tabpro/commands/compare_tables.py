# -*- coding: utf-8 -*-

import argparse

from ..core.compare import compare

def run(
    args: argparse.Namespace,
):
    compare(
        path1=args.path1,
        path2=args.path2,
        output_path=args.output_path,
        query_keys=args.query_keys,
        compare_keys=args.compare_keys,
        sheet=args.sheet,
        all_sheets=args.all_sheets,
        limit=args.limit,
        encoding=args.encoding,
    )

def setup_parser(
    parser: argparse.ArgumentParser,
):
    parser.add_argument(
        "path1",
        type=str,
        help="Path to the first table",
    )
    parser.add_argument(
        "path2",
        type=str,
        help="Path to the second table",
    )
    parser.add_argument(
        "--output-path", "--output-file", "--output", "-O",
        required=False,
        default=None,
        type=str,
        help="Path to the output table",
    )
    parser.add_argument(
        "--query-keys", "--query", '-Q',
        required=True,
        type=str,
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action="extend",
        nargs="+",
        help="primary keys for query",
    )
    parser.add_argument(
        "--compare-keys", "--compare", '-C',
        type=str,
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action="extend",
        nargs="+",
        help="keys for comparison",
    )
    parser.add_argument(
        '--sheet',
        type=str,
        default=None,
        help=(
            'Name of the Excel sheet to read (default: the first visible one; '
            'applies to every Excel input)'
        ),
    )
    parser.add_argument(
        '--all-sheets',
        action='store_true',
        help='Read every visible sheet of an Excel workbook',
    )
    parser.add_argument(
        '--limit',
        type=int,
        default=None,
        help=(
            'Load only the first N rows of each input file '
            '(applies to both files)'
        ),
    )
    parser.add_argument(
        '--encoding',
        type=str,
        default=None,
        help='Text encoding of CSV/TSV/JSON/JSONL input (e.g. cp932 for Shift-JIS)',
    )
    parser.set_defaults(handler=run)
