# -*- coding: utf-8 -*-

import argparse

from .. core.merge import merge

def run(
    args: argparse.Namespace,
):
    merge(
        previous_files=args.previous_files,
        modification_files=args.modification_files,
        keys=args.keys,
        allow_duplicate_conventional_keys=args.allow_duplicate_conventional_keys,
        allow_duplicate_modification_keys=args.allow_duplicate_modification_keys,
        ignore_not_found=args.ignore_not_found,
        output_base_data_file=args.output_base_data_file,
        output_modified_data_file=args.output_modified_data_file,
        output_remaining_data_file=args.output_remaining_data_file,
        merge_fields=args.merge_fields,
        merge_staging=args.merge_staging,
        use_staging=args.use_staging,
        sheet=args.sheet,
        all_sheets=args.all_sheets,
        limit=args.limit,
        encoding=args.encoding,
    )

def setup_parser(
    parser: argparse.ArgumentParser,
):
    parser.add_argument(
        '--previous-files', '--previous-file', '--previous', '--old', '-P',
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action='extend',
        nargs='+',
        required=True,
        help='Previous files to merge',
    )
    parser.add_argument(
        '--modification-files', '--modification', '--modify', '--modified', '--new', '-M',
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action='extend',
        nargs='+',
        required=True,
        help='Modification files to merge',
    )
    parser.add_argument(
        '--keys', '-K',
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action='extend',
        nargs='+',
        required=True,
        help='Primary keys',
    )
    parser.add_argument(
        '--allow-duplicate-conventional-keys', '--allow-duplicate-conventional',
        action='store_true',
        help='Allow duplicate keys in the previous files',
    )
    parser.add_argument(
        '--allow-duplicate-modification-keys', '--allow-duplicate-modification',
        action='store_true',
        help='Allow duplicate keys in the modification files',
    )
    parser.add_argument(
        '--ignore-not-found',
        action='store_true',
        help='Skip modification rows whose key is not in the previous files, instead of failing',
    )
    parser.add_argument(
        '--output-base-data-file', '--output-base',
        required=False,
        help='Path to output base data file',
    )
    parser.add_argument(
        '--output-modified-data-file', '--output-modified',
        required=False,
        help='Path to output modified data file',
    )
    parser.add_argument(
        '--output-remaining-data-file', '--output-remaining', '--output-remain',
        required=False,
        help='Path to output remaining data file',
    )
    parser.add_argument(
        '--merge-fields', '--merge-field', '--merge-keys', '--merge-key',
        # NOTE:
        #   action を指定しないと、オプションを複数回書いたときに
        #   後の指定が前の指定を上書きして捨ててしまう (警告も出ない)。
        #   extend にすることで繰り返し指定が累積される。
        action='extend',
        nargs='+',
        required=False,
        help='Fields to merge',
    )
    parser.add_argument(
        '--merge-staging',
        action='store_true',
        help='Merge staging fields from modification files',
    )
    parser.add_argument(
        '--use-staging', '--staging',
        action='store_true',
        help='Same as --merge-staging',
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
            '(applies to both previous and modification files)'
        ),
    )
    parser.add_argument(
        '--encoding',
        type=str,
        default=None,
        help='Text encoding of CSV/TSV/JSON/JSONL input (e.g. cp932 for Shift-JIS)',
    )
    parser.set_defaults(handler=run)
