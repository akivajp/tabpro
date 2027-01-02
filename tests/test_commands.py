# -*- coding: utf-8 -*-
'''
各コマンド (convert / sort / compare / merge / aggregate) の回帰テスト。

特に、過去に「無言で何もしない」「無言でデータを破損させる」挙動をしていた
経路を重点的に検証する。
'''

import argparse
import csv
import errno
import json
import os
import shutil
import subprocess
import sys

from collections import OrderedDict

from pathlib import Path

import pytest

from tabpro.core.aggregate import (
    aggregate,
    compare_file_columns,
    normalize_column_name,
)
from tabpro.core.compare import compare
from tabpro.core.convert import convert
from tabpro.core.merge import merge
from tabpro.core.io.extensions.io_dbq import (
    QuerySpecError,
    iter_sqlalchemy_rows,
    load_query_spec,
    mask_url,
)
from tabpro.core.sort import sort
from tabpro.core.classes.row import Row
from tabpro.core.io.loader import Loader
from tabpro.core.io.extensions.io_json import escape_json
from tabpro.core.io.extensions.manage_writers import check_writer
from tabpro.core.validate import (
    SchemaError,
    load_schema,
    validate,
    validate_row,
)

from tabpro.commands.aggregate_tables import setup_parser as setup_aggregate_parser
from tabpro.commands.compare_tables import setup_parser as setup_compare_parser
from tabpro.commands.convert_tables import setup_parser as setup_convert_parser
from tabpro.commands.merge_tables import setup_parser as setup_merge_parser
from tabpro.commands.sort_tables import setup_parser as setup_sort_parser

CSV_SAMPLE = (
    'id,name,score,note\n'
    '1,alice,10,"hello, world"\n'
    '2,bob,20,\n'
    '3,carol,30,x\n'
)

CSV_MODIFIED = (
    'id,name,score,note\n'
    '1,alice,10,"hello, world"\n'
    '2,bob,25,\n'
    '4,dave,40,y\n'
)

JSONL_SAMPLE = (
    '{"id": 1, "name": "alice", "nested": {"k": "v"}}\n'
    '{"id": 2, "name": "bob", "nested": {"k": "w"}}\n'
)

def write_file(path: Path, content: str) -> Path:
    '''テスト用の入力ファイルを UTF-8 で書き出す。'''
    path.write_text(content, encoding='utf-8')
    return path

def read_jsonl(path: Path) -> list[dict]:
    '''JSON Lines ファイルを辞書のリストとして読み込む。'''
    with open(path, 'r', encoding='utf-8') as f:
        return [json.loads(line) for line in f if line.strip()]

def read_csv(path: Path) -> list[dict]:
    '''CSV ファイルを辞書のリストとして読み込む。'''
    with open(path, 'r', encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))

def read_tsv(path: Path) -> list[dict]:
    '''TSV ファイルを辞書のリストとして読み込む。'''
    with open(path, 'r', encoding='utf-8-sig') as f:
        return list(csv.DictReader(f, delimiter='\t'))

@pytest.fixture
def csv_file(tmp_path: Path) -> Path:
    '''標準的な CSV 入力ファイル。'''
    return write_file(tmp_path / 'input.csv', CSV_SAMPLE)

@pytest.fixture
def jsonl_file(tmp_path: Path) -> Path:
    '''ネストした値を含む JSON Lines 入力ファイル。'''
    return write_file(tmp_path / 'input.jsonl', JSONL_SAMPLE)

# --- convert: 基本動作 -------------------------------------------------

def test_convert_csv_to_jsonl(csv_file: Path, tmp_path: Path):
    '''CSV から JSON Lines へ変換できる。'''
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output))
    rows = read_jsonl(output)
    assert len(rows) == 3
    assert rows[0] == {
        'id': '1', 'name': 'alice', 'score': '10', 'note': 'hello, world',
    }

def test_convert_jsonl_to_csv_flattens_nested(jsonl_file: Path, tmp_path: Path):
    '''ネストした値がドット区切りのカラムに展開される。'''
    output = tmp_path / 'out.csv'
    convert(input_files=[str(jsonl_file)], output_file=str(output))
    rows = read_csv(output)
    assert rows[0]['nested.k'] == 'v'

def test_convert_jsonl_skips_blank_lines_and_warns(tmp_path: Path, capsys):
    """
    空行 (空白のみの行を含む) はスキップされ、警告が出る。

    以前は空行があると json のパースエラーで変換全体が止まっていた。
    空行はデータを運ばないためスキップして続行するが、異常データの
    検知が目的なので、スキップした行数と行番号を報告する。
    """
    source = tmp_path / 'blank.jsonl'
    source.write_text('{"name": "alice"}\n\n{"name": "bob"}\n   \n')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output) == [{'name': 'alice'}, {'name': 'bob'}]
    captured = capsys.readouterr()
    merged = captured.out + captured.err
    assert 'blank line(s) were skipped' in merged
    assert 'blank.jsonl' in merged
    assert '(line 2, 4)' in merged

def test_convert_jsonl_many_blank_lines_warn_count_only(tmp_path: Path, capsys):
    """空行が多い場合は行番号を並べず件数だけを報告する。"""
    source = tmp_path / 'many.jsonl'
    source.write_text(
        '{"name": "alice"}\n' + '\n' * 12 + '{"name": "bob"}\n'
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output) == [{'name': 'alice'}, {'name': 'bob'}]
    captured = capsys.readouterr()
    merged = captured.out + captured.err
    assert '12 blank line(s) were skipped' in merged
    assert '(line ' not in merged

def test_convert_pick_columns(csv_file: Path, tmp_path: Path):
    '''--pick で指定したカラムのみが出力される。'''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_pick_columns=['id', 'name'],
    )
    assert read_jsonl(output)[0] == {'id': '1', 'name': 'alice'}

def test_convert_tsv_input(tmp_path: Path):
    """TSV を入力として読み込める。"""
    source = write_file(
        tmp_path / 'input.tsv',
        'id\tname\n1\talice\n2\tbob\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output) == [
        {'id': '1', 'name': 'alice'},
        {'id': '2', 'name': 'bob'},
    ]

def test_convert_limit(tmp_path: Path):
    """limit を指定すると先頭 N 行だけを変換する。"""
    source = write_file(
        tmp_path / 'input.csv',
        'id,name\n1,alice\n2,bob\n3,carol\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output), limit=2)
    assert read_jsonl(output) == [
        {'id': '1', 'name': 'alice'},
        {'id': '2', 'name': 'bob'},
    ]

def test_convert_encoding(tmp_path: Path):
    """encoding を指定すると Shift-JIS の CSV も変換できる。"""
    source = tmp_path / 'sjis.csv'
    source.write_bytes('id,name\n1,テスト\n'.encode('cp932'))
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output), encoding='cp932')
    assert read_jsonl(output) == [
        {'id': '1', 'name': 'テスト'},
    ]

def write_config(tmp_path: Path, text: str) -> str:
    """設定ファイルのテスト用ヘルパー。"""
    path = tmp_path / 'config.yaml'
    path.write_text(text)
    return str(path)

def test_convert_warns_on_unknown_config_top_level_key(
    csv_file: Path, tmp_path: Path, capsys,
):
    """
    設定ファイルの未知のトップレベルキーが警告される。

    以前は process: を proces: と書き間違えても黙って無視され、
    設定が適用されたように見えて何も変わらない納品物ができていた。
    """
    config_path = write_config(tmp_path, 'proces:\n  assign_constants:\n    x: 1\n')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'proces' in (captured.out + captured.err)

def test_convert_warns_on_unknown_process_key(
    csv_file: Path, tmp_path: Path, capsys,
):
    """process 配下の未知のキーも警告される。"""
    config_path = write_config(
        tmp_path, 'process:\n  assign_constans:\n    x: 1\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'assign_constans' in (captured.out + captured.err)

def test_convert_no_warning_for_valid_config(
    csv_file: Path, tmp_path: Path, capsys,
):
    """既知のキーのみの設定ファイルでは警告を出さない。"""
    config_path = write_config(
        tmp_path, 'process:\n  assign_constants:\n    x: 1\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)
    captured = capsys.readouterr()
    # NOTE: 'warning:' で検査する (テスト名由来のパスに 'warning' が混入するため)
    assert 'warning:' not in (captured.out + captured.err)

def test_convert_no_warnings_option_silences_config_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると設定ファイルの未知キー警告が抑制される。"""
    config_path = write_config(tmp_path, 'proces:\n  assign_constants:\n    x: 1\n')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=config_path,
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE:
    #   'warning:' で検査する。テスト名 (no_warnings) が一時ディレクトリ名に
    #   含まれ、出力中のパスに 'warning' という部分文字列が現れるため。
    assert 'warning:' not in (captured.out + captured.err)

def test_convert_warns_on_wrong_typed_process_value(
    csv_file: Path, tmp_path: Path, capsys,
):
    """
    キー名が正しくても値の型が違えば警告される。

    例: assign_constants はマッピング (key: value の集まり) なのに
    文字列を書くと、以前は黙ってスキップされ、代入したつもりの
    定数が反映されないまま納品物ができていた。
    """
    config_path = write_config(
        tmp_path, 'process:\n  assign_constants: x = 1\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'assign_constants' in (captured.out + captured.err)
    assert 'Mapping' in (captured.out + captured.err)

def test_convert_no_warnings_option_silences_typed_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると型違いの警告も抑制される。"""
    config_path = write_config(
        tmp_path, 'process:\n  assign_constants: x = 1\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=config_path,
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE: 上のテストと同様、テスト名由来のパスに 'warning' が混入するため
    assert 'warning:' not in (captured.out + captured.err)

def test_filter_wrong_type_still_raises(csv_file: Path, tmp_path: Path):
    """
    filter の型違いは既存どおり ValueError のまま (警告で置き換えない)。

    filter / push / assign_array は既存の実装がエラーを出すため、
    新規の警告対象には含めない (挙動不変)。
    """
    config_path = write_config(tmp_path, 'process:\n  filter: field=a\n')
    output = tmp_path / 'out.jsonl'
    with pytest.raises(ValueError, match='Filter must be a list'):
        convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)

def test_convert_warns_on_unmatched_ignore_entries(
    csv_file: Path, tmp_path: Path, capsys,
):
    """
    一致しない --ignore 指定が警告される。

    以前はファイル名や行番号のタイポが黙って無視され、除外したつもりの
    行が納品物に残っていた。
    """
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        ignore_file_rows=['people.cvs:1'],
    )
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'people.cvs:1' in (captured.out + captured.err)

def test_convert_no_warnings_option_silences_ignore_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると --ignore 未一致の警告も抑制される。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        ignore_file_rows=['people.cvs:1'],
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE: 上のテストと同様、テスト名由来のパスに 'warning' が混入するため
    assert 'warning:' not in (captured.out + captured.err)

def test_convert_tsv_output(csv_file: Path, tmp_path: Path):
    """TSV を出力先として書き出せる。"""
    output = tmp_path / 'out.tsv'
    convert(input_files=[str(csv_file)], output_file=str(output))
    rows = read_tsv(output)
    assert len(rows) == 3
    # NOTE: カンマを含む値がタブ区切りではそのまま保持される
    assert rows[0]['note'] == 'hello, world'

def test_convert_rejects_output_same_as_input(tmp_path: Path):
    """
    入力と出力が同じパスならエラーになる。

    以前は convert のストリーミング書き込みが入力の読み込みと競合し、
    exit 0 で入力ファイルが空に化けていた (データ消失)。
    """
    source = tmp_path / 'same.csv'
    source.write_text('id,name\n1,alice\n')
    with pytest.raises(ValueError, match='would destroy the input'):
        convert(input_files=[str(source)], output_file=str(source))
    # NOTE: 入力ファイルの内容が壊れていないこと
    assert source.read_text() == 'id,name\n1,alice\n'

def test_convert_rejects_filtered_out_output_same_as_input(tmp_path: Path):
    """除外行の出力先も入力と同じパスならエラーになる。"""
    source = tmp_path / 'same.csv'
    source.write_text('id,name\n1,alice\n')
    with pytest.raises(ValueError, match='would destroy the input'):
        convert(
            input_files=[str(source)],
            output_file=str(tmp_path / 'out.jsonl'),
            output_file_filtered_out=str(source),
        )
    assert source.read_text() == 'id,name\n1,alice\n'

def test_convert_rejects_directory_output(tmp_path: Path):
    """出力先が既存ディレクトリなら原因が伝わるエラーになる。"""
    outdir = tmp_path / 'outdir'
    outdir.mkdir()
    with pytest.raises(ValueError, match='output path is a directory'):
        convert(input_files=[str(tmp_path / 'whatever.csv')], output_file=str(outdir))

def test_convert_rejects_output_paths_overlapping_each_other(tmp_path: Path):
    """
    本出力と除外行出力が同じパスならエラーになる。

    以前は filtered-out 側の writer が後から同じパスを truncate し、
    本出力を破壊していた (先に書かれた行が消える)。
    """
    source = tmp_path / 'in.csv'
    source.write_text('id,name\n1,alice\n2,bob\n')
    same = tmp_path / 'same.csv'
    with pytest.raises(ValueError, match='are the same path'):
        convert(
            input_files=[str(source)],
            output_file=str(same),
            output_file_filtered_out=str(same),
        )

def test_validate_rejects_output_same_as_input(tmp_path: Path):
    """
    validate の出力先が入力と同じパスならエラーになる。

    以前は validate にもガードが無く、writer の構築時 truncate により
    入力ファイルが空に化けていた (convert と同じデータ消失)。
    """
    source = tmp_path / 'in.csv'
    source.write_text('id,name\n1,alice\n')
    schema = tmp_path / 'schema.yaml'
    schema.write_text('columns:\n  id:\n    type: int\n')
    with pytest.raises(ValueError, match='would destroy the input'):
        validate(
            input_files=[str(source)],
            schema_path=str(schema),
            output_valid=str(source),
        )
    assert source.read_text() == 'id,name\n1,alice\n'

def test_validate_rejects_output_paths_overlapping_each_other(tmp_path: Path):
    """valid / invalid の書き出し先が同じパスならエラーになる。"""
    source = tmp_path / 'in.csv'
    source.write_text('id,name\n1,alice\n')
    schema = tmp_path / 'schema.yaml'
    schema.write_text('columns:\n  id:\n    type: int\n')
    same = tmp_path / 'same.csv'
    with pytest.raises(ValueError, match='are the same path'):
        validate(
            input_files=[str(source)],
            schema_path=str(schema),
            output_valid=str(same),
            output_invalid=str(same),
        )

def test_merge_rejects_output_same_as_input(tmp_path: Path):
    """
    merge の出力先が入力と同じパスならエラーになる。

    以前は冒頭で get_writer() を呼ぶため構築時 truncate により、
    後続の処理がエラーでも入力ファイルが空に化けていた。
    """
    base = tmp_path / 'base.csv'
    base.write_text('id,name\n1,alice\n')
    mods = tmp_path / 'mods.csv'
    mods.write_text('id,mail\n1,a@example.com\n')
    with pytest.raises(ValueError, match='would destroy the input'):
        merge(
            previous_files=[str(base)],
            modification_files=[str(mods)],
            keys=['id'],
            output_base_data_file=str(base),
        )
    assert base.read_text() == 'id,name\n1,alice\n'

def test_convert_warns_when_no_output_is_given(csv_file: Path, capsys):
    """出力の指定を忘れたときは、何も書かないことを知らせる (--no-warnings で消せる)。"""
    convert(input_files=[str(csv_file)])
    captured = capsys.readouterr()
    assert 'no output file was given' in (captured.out + captured.err)
    convert(input_files=[str(csv_file)], no_warnings=True)
    captured = capsys.readouterr()
    assert 'no output file was given' not in (captured.out + captured.err)

def test_merge_warns_when_no_output_is_given(tmp_path: Path, capsys):
    """merge も、書き出し先が1つも無ければ知らせる。"""
    base = tmp_path / 'base.csv'
    base.write_text('id,name\n1,alice\n')
    mods = tmp_path / 'mods.csv'
    mods.write_text('id,name\n1,bob\n')
    merge(previous_files=[str(base)], modification_files=[str(mods)], keys=['id'])
    captured = capsys.readouterr()
    assert 'no output file was given' in (captured.out + captured.err)

def test_merge_rejects_output_paths_overlapping_each_other(tmp_path: Path):
    """3つの書き出し先のうち2つが同じパスならエラーになる。"""
    base = tmp_path / 'base.csv'
    base.write_text('id,name\n1,alice\n')
    mods = tmp_path / 'mods.csv'
    mods.write_text('id,mail\n1,a@example.com\n')
    same = tmp_path / 'same.csv'
    with pytest.raises(ValueError, match='are the same path'):
        merge(
            previous_files=[str(base)],
            modification_files=[str(mods)],
            keys=['id'],
            output_modified_data_file=str(same),
            output_remaining_data_file=str(same),
        )

def test_merge_failed_run_does_not_truncate_existing_outputs(tmp_path: Path):
    """
    merge が途中で失敗しても、既存の出力先ファイルは truncate されない。

    以前は読み込みの前に get_writer() を呼ぶため、出力先ファイルが
    構築時 truncate され、エラー終了時に空のファイルが残っていた。
    """
    base = tmp_path / 'base.csv'
    base.write_text('id,name\n1,alice\n')
    # NOTE: id の型が一致しないキーは見つからずエラーになる
    mods = tmp_path / 'mods.csv'
    mods.write_text("id,mail\n'1',a@example.com\n")
    existing = tmp_path / 'existing.csv'
    existing.write_text('precious,content\nkeep,me\n')
    with pytest.raises(Exception):
        merge(
            previous_files=[str(base)],
            modification_files=[str(mods)],
            keys=['id'],
            output_base_data_file=str(existing),
        )
    assert existing.read_text() == 'precious,content\nkeep,me\n'

@pytest.mark.parametrize('options, expected', [
    ({}, ['id', 'name', 'score', 'note']),
    ({'list_pick_columns': ['key=id', 'total']}, ['key', 'total']),
])
def test_header_is_written_when_every_row_is_filtered_out(
    csv_file: Path, tmp_path: Path, options: dict, expected: list[str],
):
    '''
    全行が除外されても、CSV と Excel に見出しが書かれること。

    回帰テスト: 以前は見出しの無い 0 バイトの CSV になっていた。
    '''
    output = tmp_path / 'out.csv'
    book = tmp_path / 'out.xlsx'
    rejected = tmp_path / 'rejected.csv'
    for path in [output, book]:
        convert(
            input_files=[str(csv_file)], output_file=str(path),
            list_actions=['filter:id==none'], **options,
        )
    assert output.read_text(encoding='utf-8') == ','.join(expected) + '\n'
    # NOTE: 見出しだけの入力を次の段で読んでも、見出しが引き継がれる
    for source in [output, book]:
        convert(
            input_files=[str(source)], output_file=str(tmp_path / 'next.tsv'),
            output_file_filtered_out=str(rejected),
        )
        assert (tmp_path / 'next.tsv').read_text(encoding='utf-8') \
            == '\t'.join(expected) + '\n'
    # NOTE: 外れた行の有無をファイルの大きさで調べる使い方のため、空のままにする
    assert rejected.stat().st_size == 0

def test_header_without_rows_follows_nested_and_omitted_columns(tmp_path: Path):
    '''行が無いときの見出しが、行があるときの列と一致すること。'''
    source = write_file(
        tmp_path / 'in.jsonl', '{"id": 1, "u": {"a": 1, "b": 2}, "memo": "x"}\n',
    )
    for options in [
        {'list_actions': ['omit:memo', 'omit:u.a:purge']},
        {'list_pick_columns': ['v=u', 'id']},
    ]:
        headers = []
        for extra in [[], ['filter:id==none']]:
            output = tmp_path / 'out.csv'
            convert(
                input_files=[str(source)], output_file=str(output),
                **{**options, 'list_actions': options.get('list_actions', []) + extra},
            )
            headers.append(output.read_text(encoding='utf-8').splitlines()[0])
        assert headers[0] == headers[1]

def test_writer_error_mentions_path_for_extensionless_output(tmp_path: Path):
    """拡張子の無い出力先でも、どのパスが問題かがメッセージに含まれる。"""
    with pytest.raises(ValueError, match='noext'):
        check_writer(str(tmp_path / 'noext'))

def test_convert_warns_on_missing_pick_column(csv_file: Path, tmp_path: Path, capsys):
    """
    --pick に存在しない列を指定すると警告される。

    以前はタイポした列名が黙って無視され、出力の列が静かに欠けていた。
    """
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_pick_columns=['id', 'no-such-col'],
    )
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'no-such-col' in (captured.out + captured.err)

def test_convert_no_warnings_option_silences_missing_pick_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると --pick 列欠落の警告も抑制される。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_pick_columns=['id', 'no-such-col'],
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE: 上のテストと同様、テスト名由来のパスに 'warning' が混入するため
    assert 'warning:' not in (captured.out + captured.err)

def test_convert_multi_file_pick_warns_only_for_lacking_file(
    csv_file: Path, tmp_path: Path, capsys,
):
    """
    複数ファイル連結では、その列を欠くファイルだけが警告される。

    「一部のファイルにしか無い列」を寛容に扱う意図を保つため、
    警告は行ごとではなくファイル単位で1回だけ出る。
    """
    other = tmp_path / 'other.csv'
    other.write_text('id,extra\n4,z\n')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file), str(other)],
        output_file=str(output),
        list_pick_columns=['id', 'name'],
    )
    captured = capsys.readouterr()
    # NOTE:
    #   name 列が無いのは other のみ。警告は全体で1回だけ出る。
    #   rich の折り返しで文が分断されるため、途切れない部分で数える。
    text = captured.out + captured.err
    assert text.count('--pick column(s)') == 1
    assert 'other.csv' in text
    # NOTE: 出力自体は従来どおり (name 列が無い行は黙って列欠け)
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert rows[0] == {'id': '1', 'name': 'alice'}
    assert rows[-1] == {'id': '4'}

def test_config_duplicate_keys_warned(csv_file: Path, tmp_path: Path, capsys):
    """
    設定ファイルの重複キーが警告される。

    YAML 標準どおり後勝ち (後の値が有効) は変わらないが、
    コピペミスで「書いたはずの設定が消える」事故に気づけるようにする。
    """
    config_path = write_config(
        tmp_path,
        'process:\n  assign_constants:\n    x: AAA\n  assign_constants:\n    x: BBB\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=config_path,
        list_pick_columns=['x'],
    )
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'duplicate key' in (captured.out + captured.err)
    # NOTE: 重複しているのは assign_constants キーの方
    assert "'assign_constants'" in (captured.out + captured.err)
    # NOTE: 後勝ちで後の値 (BBB) が使われる
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert rows == [{'x': 'BBB'}, {'x': 'BBB'}, {'x': 'BBB'}]

def test_convert_no_warnings_option_silences_duplicate_key_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると重複キーの警告も抑制される。"""
    config_path = write_config(
        tmp_path,
        'process:\n  assign_constants:\n    x: AAA\n  assign_constants:\n    x: BBB\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=config_path,
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE: 上のテストと同様、テスト名由来のパスに 'warning' が混入するため
    assert 'warning:' not in (captured.out + captured.err)

def test_json_non_array_input_error_message(tmp_path: Path):
    """
    配列でない .json はエラーになる (単一オブジェクトは受理しない)。

    メッセージは期待する形 (配列) と実際の型の両方を伝える。
    """
    source = tmp_path / 'one.json'
    source.write_text('{"id": 1, "name": "alice"}')
    loader = Loader(str(source))
    with pytest.raises(ValueError, match='expected a JSON array of objects'):
        list(loader)

def test_config_warns_on_non_mapping_process(csv_file: Path, tmp_path: Path, capsys):
    """
    トップレベルの process に Mapping 以外の値を書くと警告される。

    例: process: hello (文字列) の場合、process 配下の設定全体が
    以前は黙って無視されていた。
    """
    config_path = write_config(tmp_path, 'process: hello\n')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), config_path=config_path)
    captured = capsys.readouterr()
    # NOTE: rich の折り返しで文が分断されるため、途切れない部分で検査する
    assert 'warning' in (captured.out + captured.err)
    assert 'mapping, got str' in (captured.out + captured.err)
    assert "'hello'" in (captured.out + captured.err)

def test_convert_no_warnings_option_silences_non_mapping_process_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると process の型違い警告も抑制される。"""
    config_path = write_config(tmp_path, 'process: hello\n')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=config_path,
        no_warnings=True,
    )
    captured = capsys.readouterr()
    # NOTE: 上のテストと同様、テスト名由来のパスに 'warning' が混入するため
    assert 'warning:' not in (captured.out + captured.err)

def test_sheet_option_on_non_excel_input_warns(
    monkeypatch, csv_file: Path, tmp_path: Path, capsys,
):
    """
    非 Excel 入力に --sheet を指定すると警告される。

    以前は黙って読み捨てられ、Excel 用オプションの指定間違いに
    気づけなかった。
    """
    import tabpro.core.io.loader as loader_module

    # NOTE: プロセス全体で1回だけ警告するフラグをテストごとに戻す
    monkeypatch.setattr(loader_module, '_warned_sheet_option_ignored', False)
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file)], output_file=str(output), sheet='no-such')
    captured = capsys.readouterr()
    assert 'applies to Excel files only' in (captured.out + captured.err)

def test_sheet_option_warning_fires_once_for_multiple_files(
    monkeypatch, csv_file: Path, tmp_path: Path, capsys,
):
    """複数の非 Excel 入力でも警告は1回だけ出る。"""
    import tabpro.core.io.loader as loader_module

    monkeypatch.setattr(loader_module, '_warned_sheet_option_ignored', False)
    other = tmp_path / 'other.csv'
    other.write_text('id,extra\n4,z\n')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(csv_file), str(other)], output_file=str(output), sheet='x')
    captured = capsys.readouterr()
    text = captured.out + captured.err
    assert text.count('applies to Excel files only') == 1

def test_aggregate_warns_on_unknown_keys_to_option(csv_file: Path, tmp_path: Path, capsys):
    """
    --keys-to-* に存在しない列を指定すると警告される。

    以前はタイポした列名が黙って無視され、集計結果に痕跡が残らなかった。
    """
    output = tmp_path / 'aggregated.json'
    aggregate(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_keys_to_show_duplicates=['no-such-col'],
        list_keys_to_show_all_count=['also-missing'],
        list_keys_to_expand=['id'],
    )
    captured = capsys.readouterr()
    text = captured.out + captured.err
    assert '--keys-to-show-duplicates' in text
    assert "'no-such-col'" in text
    assert "'also-missing'" in text

def test_aggregate_no_warnings_option_silences_unknown_keys_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定すると --keys-to-* の未知列警告も抑制される。"""
    output = tmp_path / 'aggregated.json'
    aggregate(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_keys_to_show_duplicates=['no-such-col'],
        no_warnings=True,
    )
    captured = capsys.readouterr()
    assert 'not found in any input file' not in (captured.out + captured.err)

def test_validate_warns_on_unknown_schema_top_level_keys(
    csv_file: Path, tmp_path: Path, capsys,
):
    """
    スキーマの未知のトップレベルキーが警告される。

    以前は unknown_colums のようなタイポが黙って無視され、意図した
    検査モードが効いていなくても気づけなかった。
    """
    schema = tmp_path / 'unknown_key.yaml'
    schema.write_text(
        "columns:\n  id:\n    type: int\nunknown_colums: warn\n"
    )
    validate(input_files=[str(csv_file)], schema_path=str(schema))
    captured = capsys.readouterr()
    text = captured.out + captured.err
    assert 'unknown key(s) "unknown_colums"' in text
    assert 'were ignored' in text

def test_validate_no_warnings_option_silences_schema_key_warning(
    csv_file: Path, tmp_path: Path, capsys,
):
    """no_warnings を指定するとスキーマ未知キーの警告も抑制される。"""
    schema = tmp_path / 'unknown_key.yaml'
    schema.write_text(
        "columns:\n  id:\n    type: int\nunknown_colums: warn\n"
    )
    validate(
        input_files=[str(csv_file)],
        schema_path=str(schema),
        no_warnings=True,
    )
    captured = capsys.readouterr()
    assert 'unknown key(s)' not in (captured.out + captured.err)

def test_ragged_jsonl_is_written_to_csv(tmp_path: Path, capsys):
    """
    回帰テスト: 行ごとに列が違うデータを CSV に書けること。

    以前は、最初の行に無い列が現れるとエラーになっていた。
    """
    source = write_file(
        tmp_path / 'ragged.jsonl',
        '{"id": 1, "note": "a\\r\\nb,\\"c\\""}\n{"mail": "x", "id": 2}\n'
        '{"id": 3, "u": {"k": "\\r"}, "mail": null}\n',
    )
    output = tmp_path / 'out.csv'
    convert(input_files=[str(source)], output_file=str(output))
    with open(output, encoding='utf-8', newline='') as f:
        assert list(csv.reader(f)) == [
            ['id', 'note', 'mail', 'u.k'],
            ['1', 'a\r\nb,"c"', '', ''],
            ['2', '', 'x', ''],
            ['3', '', '', '\r'],
        ]
    captured = capsys.readouterr()
    # NOTE: 行末に付くファイル名が文の途中に混ざるため、折り返されない部分で調べる
    assert "warning: column(s) ['mail', 'u.k']" in captured.out + captured.err
    assert sorted(path.name for path in tmp_path.iterdir()) == ['out.csv', 'ragged.jsonl']
    # NOTE: --pick があれば、その順に並べ、警告しない
    convert(
        input_files=[str(source)], output_file=str(output),
        list_pick_columns=['mail', 'user=u', 'id'],
    )
    assert output.read_text(encoding='utf-8') == 'mail,user.k,id\n,,1\nx,,2\n,"\n",3\n'
    captured = capsys.readouterr()
    assert 'warning: column(s)' not in (captured.out + captured.err)

def test_merge_can_add_a_column_to_a_later_row(tmp_path: Path):
    """回帰テスト: 修正で足した列が2行目以降だけにあっても、CSV に書けること。"""
    base = write_file(tmp_path / 'base.csv', 'id,name\n1,a\n2,b\n')
    new = write_file(tmp_path / 'new.csv', 'id,memo\n2,x\n')
    output = tmp_path / 'out.csv'
    merge(
        previous_files=[str(base)], modification_files=[str(new)], keys=['id'],
        output_base_data_file=str(output),
    )
    rows = read_csv(output)
    assert [(row['id'], row['memo']) for row in rows] == [('1', ''), ('2', 'x')]

def test_ragged_jsonl_csv_error_mentions_row_origin(tmp_path: Path):
    """
    見出しを後から直せない出力先では、行の出自を示してエラーにする。

    ハードリンクのある出力先には直接書き込むため、見出しを直せない。
    """
    source = tmp_path / 'ragged.jsonl'
    source.write_text('{"id": 1, "name": "alice"}\n{"id": 2, "mail": "x"}\n')
    output = write_file(tmp_path / 'out.csv', '')
    os.link(output, tmp_path / 'link.csv')
    with pytest.raises(ValueError, match='while writing input row 2 of .*ragged.jsonl'):
        convert(input_files=[str(source)], output_file=str(output))


def test_convert_tsv_round_trip(tmp_path: Path):
    """CSV -> TSV -> CSV で内容が保たれる。"""
    source = write_file(tmp_path / 'input.csv', CSV_SAMPLE)
    intermediate = tmp_path / 'mid.tsv'
    output = tmp_path / 'out.csv'
    convert(input_files=[str(source)], output_file=str(intermediate))
    convert(input_files=[str(intermediate)], output_file=str(output))
    assert read_csv(output) == read_csv(source)

def test_convert_preserves_newline_in_quoted_field(tmp_path: Path):
    """引用符で囲まれたフィールド内の改行が保持される。"""
    source = write_file(
        tmp_path / 'input.csv',
        'id,note\n1,"line1\nline2"\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output)[0]['note'] == 'line1\nline2'

def test_csv_too_many_fields_raises_with_row_number(tmp_path: Path):
    """ヘッダーより列数が多い行は、行番号を含むエラーで止まる。

    回帰テスト: 以前は IndexError で落ちて行番号などの文脈が無かった。
    """
    source = write_file(
        tmp_path / 'input.csv',
        'id,name,score\n'
        '1,alice,10\n'
        '2,bob,20,extra\n',
    )
    output = tmp_path / 'out.jsonl'
    with pytest.raises(ValueError, match=r'row 3 .*4 fields'):
        convert(input_files=[str(source)], output_file=str(output))

def test_csv_too_few_fields_raises_with_row_number(tmp_path: Path):
    """ヘッダーより列数が少ない行は、黙って列を欠落させずエラーにする。"""
    source = write_file(
        tmp_path / 'input.csv',
        'id,name,score\n'
        '1,alice\n',
    )
    output = tmp_path / 'out.jsonl'
    with pytest.raises(ValueError, match=r'row 2 .*2 fields'):
        convert(input_files=[str(source)], output_file=str(output))

# --- Excel: シート選択と旧形式 -------------------------------------------

DATA_DIR = Path(__file__).parent / 'data'

def write_workbook(path: Path, sheets: dict[str, list[dict]]) -> Path:
    """複数シートを持つ .xlsx を作成する。"""
    import pandas as pd
    with pd.ExcelWriter(path) as writer:
        for name, records in sheets.items():
            pd.DataFrame(records).to_excel(writer, sheet_name=name, index=False)
    return path

@pytest.fixture
def workbook(tmp_path: Path) -> Path:
    """3枚のシートを持つブック。"""
    return write_workbook(tmp_path / 'book.xlsx', {
        'first': [{'id': 1, 'name': 'alice'}, {'id': 2, 'name': 'bob'}],
        'second': [{'id': 3, 'name': 'carol'}],
        'third': [{'id': 4, 'name': 'dave'}],
    })

def test_excel_reads_the_first_sheet_by_default(
    workbook: Path, tmp_path: Path,
):
    """既定では最初の可視シートのみを読む (従来どおり)。"""
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(workbook)], output_file=str(output))
    assert [row['name'] for row in read_jsonl(output)] == ['alice', 'bob']

def test_excel_warns_when_sheets_are_skipped(
    workbook: Path, tmp_path: Path, capsys,
):
    """
    回帰テスト: 読み飛ばすシートがあることが利用者に伝わること。

    以前は複数シートがあっても最初の1枚だけを黙って読み、
    残りのデータが何の表示も無く欠落していた。
    """
    convert(
        input_files=[str(workbook)],
        output_file=str(tmp_path / 'out.jsonl'),
    )
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'second' in (captured.out + captured.err)

def test_excel_sheet_can_be_chosen(workbook: Path, tmp_path: Path):
    """--sheet で読むシートを指定できる。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(workbook)],
        output_file=str(output),
        sheet='second',
    )
    assert [row['name'] for row in read_jsonl(output)] == ['carol']

def test_excel_unknown_sheet_is_rejected(workbook: Path, tmp_path: Path):
    """存在しないシート名は、名前と候補を添えて拒否される。"""
    with pytest.raises(ValueError, match='Sheet not found'):
        convert(
            input_files=[str(workbook)],
            output_file=str(tmp_path / 'out.jsonl'),
            sheet='nosuch',
        )

def test_excel_all_sheets(workbook: Path, tmp_path: Path):
    """--all-sheets で全ての可視シートが読まれる。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(workbook)],
        output_file=str(output),
        all_sheets=True,
    )
    assert [row['name'] for row in read_jsonl(output)] == \
        ['alice', 'bob', 'carol', 'dave']

def test_excel_all_sheets_records_the_sheet_name(
    workbook: Path, tmp_path: Path,
):
    """--all-sheets では、どのシート由来かが staging に残る。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(workbook)],
        output_file=str(output),
        all_sheets=True,
        output_debug=True,
    )
    rows = read_jsonl(output)
    assert rows[0]['__staging__']['__sheet__'] == 'first'
    assert rows[2]['__staging__']['__sheet__'] == 'second'

def test_excel_all_sheets_keeps_the_input_record_clean(
    workbook: Path, tmp_path: Path,
):
    """シート名が、入力値の記録 (__input__) に混入しない。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(workbook)],
        output_file=str(output),
        all_sheets=True,
        output_debug=True,
    )
    recorded = read_jsonl(output)[0]['__staging__']['__input__']
    assert '__staging__' not in recorded
    assert list(recorded['__values__'].values()) == ['1', 'alice']

def test_legacy_xls_can_be_read(tmp_path: Path):
    """旧形式 (.xls) を読み込める。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(DATA_DIR / 'legacy.xls')],
        output_file=str(output),
    )
    assert [row['name'] for row in read_jsonl(output)] == ['alice', 'bob']

def test_legacy_xls_all_sheets(tmp_path: Path):
    """旧形式でも --all-sheets が効く。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(DATA_DIR / 'legacy.xls')],
        output_file=str(output),
        all_sheets=True,
    )
    assert [row['name'] for row in read_jsonl(output)] == \
        ['alice', 'bob', 'carol']

def test_legacy_xls_cannot_be_written(tmp_path: Path):
    """.xls は読めるが書けないことが、そう明示される。"""
    with pytest.raises(ValueError, match='read but not written'):
        convert(
            input_files=[str(DATA_DIR / 'legacy.xls')],
            output_file=str(tmp_path / 'out.xls'),
        )

# --- 由来情報 (staging) の引き継ぎ ---------------------------------------

def test_existing_provenance_is_not_overwritten(tmp_path: Path):
    """
    既に由来情報を持つ行は、中間ファイルを経由しても上書きされない。

    納品物に問題があったとき、最初の入力ファイルの何行目が元だったかを
    辿れることに依存した運用があるため、この性質を固定する。
    """
    source = write_file(
        tmp_path / 'mid.jsonl',
        '{"id": "1", "name": "alice", '
        '"__staging__": {"__file__": "original.csv", "__row_index__": 7}}\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)],
        output_file=str(output),
        output_debug=True,
        list_actions=['cast:id=id:as=int'],
        list_pick_columns=['id', 'name'],
    )
    staging = read_jsonl(output)[0]['__staging__']
    assert staging['__file__'] == 'original.csv'
    assert staging['__row_index__'] == 7

def test_provenance_is_dropped_for_delivery(tmp_path: Path):
    """既定では、納品用に由来情報が落とされる。"""
    source = write_file(
        tmp_path / 'mid.jsonl',
        '{"id": "1", "__staging__": {"__file__": "original.csv"}}\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output)[0] == {'id': '1'}

# --- parse アクション ---------------------------------------------------

def test_parse_action_as_json_is_applied(tmp_path: Path):
    '''
    回帰テスト: as=json 指定の parse が無言で無視されないこと。

    setup_parse_action のインデント誤りにより、以前は as=boolean 以外の
    指定が一切登録されず、エラーも出ないまま何も起きなかった。
    '''
    source = write_file(
        tmp_path / 'input.csv',
        'id,payload\n1,"{""a"": 1}"\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)],
        output_file=str(output),
        list_actions=['parse:parsed=payload:as=json'],
        list_pick_columns=['id', 'parsed'],
    )
    rows = read_jsonl(output)
    assert rows[0]['parsed'] == {'a': 1}

def test_parse_action_rejects_unknown_type(csv_file: Path, tmp_path: Path):
    '''未対応の as 指定は明示的にエラーになる。'''
    with pytest.raises(ValueError):
        convert(
            input_files=[str(csv_file)],
            output_file=str(tmp_path / 'out.jsonl'),
            list_actions=['parse:x=note:as=unknown'],
        )

# --- フィルタと除外行の書き出し -----------------------------------------

def test_filter_writes_filtered_out_rows(csv_file: Path, tmp_path: Path):
    """
    回帰テスト: --output-file-filtered-out が機能すること。

    以前は Row ではなく row.flat (OrderedDict) を蓄積していたため、
    書き出し時に AttributeError で必ず落ちていた。
    """
    output = tmp_path / 'out.jsonl'
    rejected = tmp_path / 'rejected.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        output_file_filtered_out=str(rejected),
        list_actions=['filter:name==bob'],
    )
    assert [row['name'] for row in read_jsonl(output)] == ['bob']
    assert [row['name'] for row in read_jsonl(rejected)] == ['alice', 'carol']

def test_filter_writes_filtered_out_rows_to_csv(csv_file: Path, tmp_path: Path):
    """除外行の書き出しは CSV でも機能する。"""
    rejected = tmp_path / 'rejected.csv'
    convert(
        input_files=[str(csv_file)],
        output_file=str(tmp_path / 'out.csv'),
        output_file_filtered_out=str(rejected),
        list_actions=['filter:name==bob'],
    )
    assert [row['name'] for row in read_csv(rejected)] == ['alice', 'carol']

def test_filter_writes_empty_filtered_out_file_when_nothing_rejected(
    csv_file: Path, tmp_path: Path,
):
    '''除外行が 0 件でも空のファイルが出力される。

    回帰テスト: 以前は行が 1 件も除外されないとファイル自体を作らなかった
    ため、その存在を前提にする後続のパイプラインが
    「除外が多かった日にだけ落ちる」不安定な挙動になっていた。
    '''
    rejected = tmp_path / 'rejected.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(tmp_path / 'out.jsonl'),
        output_file_filtered_out=str(rejected),
        list_actions=['filter:name!=nobody'],
    )
    assert rejected.exists()
    assert read_jsonl(rejected) == []

def test_filter_by_regex(csv_file: Path, tmp_path: Path):
    """正規表現によるフィルタが機能する。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['filter:name=~^a'],
    )
    assert [row['name'] for row in read_jsonl(output)] == ['alice']

def test_filter_regex_containing_equals_is_parsed_as_regex():
    '''正規表現に '==' を含む '=~' 指定は '=~' として分解される。

    回帰テスト: 以前は判定順序が固定 ('==' を常に先に確認) だったため、
    'filter:name=~a==b' が演算子 '=='・フィールド 'name=~a' に誤分解され、
    存在しないフィールドを参照して全行が黙って落ちていた。
    '''
    from types import SimpleNamespace

    from tabpro.core.actions.filter_row import setup_filter_action

    config = SimpleNamespace(actions=[])
    setup_filter_action(config, 'filter:comment=~hel==lo')
    assert len(config.actions) == 1
    assert config.actions[0].field == 'comment'
    assert config.actions[0].operator == '=~'
    assert config.actions[0].value == 'hel==lo'

def test_filter_comparison_operators_still_resolve_to_two_char_operator():
    '''同位置に候補が複数ある場合はより長い演算子が優先される。

    'score>=25' は '>=' と '>' の両方が同位置に現れるため、
    左端規則だけだと '>' と残り '=25' に誤って分解されうる。
    '''
    from types import SimpleNamespace

    from tabpro.core.actions.filter_row import setup_filter_action

    for expression, operator in [('score>=25', '>='), ('score<=25', '<=')]:
        config = SimpleNamespace(actions=[])
        setup_filter_action(config, f'filter:{expression}')
        assert config.actions[0].operator == operator
        assert config.actions[0].value == '25'

def test_filter_regex_with_equals_matches_rows(tmp_path: Path):
    '''正規表現に '==' を含む '=~' 指定で実際に行を絞り込める。'''
    source = write_file(
        tmp_path / 'input.csv',
        'id,comment\n1,a==b\n2,other\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)],
        output_file=str(output),
        list_actions=['filter:comment=~^a==b$'],
    )
    assert [row['id'] for row in read_jsonl(output)] == ['1']

def test_zero_and_false_are_not_empty(tmp_path: Path):
    '''
    0 と false の行が空とみなされず、filter-not-empty で残ること。

    回帰テスト: 以前は真偽値で判定しており、点数が 0 の行が黙って落ちていた。
    '''
    values = ['0', 'false', '0.0', '1', '""', 'null', '[]']
    source = write_file(tmp_path / 'in.jsonl', ''.join(
        f'{{"id": {index}, "x": {value}}}\n' for index, value in enumerate(values)
    ) + '{"id": 7}\n')
    for action, expected in [
        ('filter-not-empty:x', [0, 1, 2, 3]),
        ('filter-empty:x', [4, 5, 6, 7]),
    ]:
        output = tmp_path / 'out.jsonl'
        convert(input_files=[str(source)], output_file=str(output), list_actions=[action])
        assert [row['id'] for row in read_jsonl(output)] == expected

@pytest.mark.parametrize('value, accepted', [
    (0, True), (False, True), ('', False), (None, False), ([], False),
])
def test_assign_required_accepts_zero_and_false(value, accepted: bool):
    '''assign の required が、0 と false を値として受け付けること。'''
    from tabpro.core.actions.assign import AssignConfig, assign

    row = Row.from_dict({'x': value})
    config = AssignConfig(target='y', source='x', required=True)
    if accepted:
        assert assign(row, config).staging['y'] == value
    else:
        with pytest.raises(ValueError, match='not found or empty'):
            assign(row, config)

# --- CLI アクション文字列の '=' を含む値の分割 --------------------------

def test_filter_value_containing_operator_is_split_at_first_operator():
    '''値に '==' を含むフィルタ指定でも最初の演算子のみで分割される。

    回帰テスト: 以前は maxsplit 無しの split だったため、値に演算子が
    含まれると too many values to unpack でクラッシュしていた。
    '''
    from types import SimpleNamespace

    from tabpro.core.actions.filter_row import setup_filter_action

    config = SimpleNamespace(actions=[])
    setup_filter_action(config, 'filter:comment==hello==world')
    assert len(config.actions) == 1
    assert config.actions[0].field == 'comment'
    assert config.actions[0].operator == '=='
    assert config.actions[0].value == 'hello==world'

def test_action_option_value_containing_equals():
    '''オプション値に '=' を含む指定 (default=a=b) でも正しく分割される。

    回帰テスト: 以前は options 分割が split('=') だったため、
    値に '=' が含まれると too many values to unpack でクラッシュしていた。
    '''
    from types import SimpleNamespace

    from tabpro.core.actions.assign import AssignConfig
    from tabpro.core.actions.setup_actions import setup_actions_with_args

    config = SimpleNamespace(actions=[])
    setup_actions_with_args(config, ['assign:label=label:default=a=b'])
    assert isinstance(config.actions[0], AssignConfig)
    assert config.actions[0].assign_default is True
    assert config.actions[0].default_value == 'a=b'

def test_assign_format_accepts_format_containing_equals():
    '''書式に '=' を含む assign-format 指定が分割エラーにならない。

    回帰テスト: 以前は split('=') だったため、書式に '=' が含まれると
    Expected 2 fields separated by "=" エラーになっていた。
    '''
    from types import SimpleNamespace

    from tabpro.core.actions.assign_format import setup_assign_format_action
    from tabpro.core.config import AssignFormatConfig

    config = SimpleNamespace(actions=[])
    setup_assign_format_action(config, 'assign-format:label=a={id}')
    assert isinstance(config.actions[0], AssignFormatConfig)
    assert config.actions[0].target == 'label'
    assert config.actions[0].format == 'a={id}'

def test_assign_format_with_equals_in_template(csv_file: Path, tmp_path: Path):
    ''''=' を含む書式で実際に変換できる。'''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['assign-format:label=name={name}'],
        list_pick_columns=['id', 'label'],
    )
    assert read_jsonl(output)[0]['label'] == 'name=alice'

def test_filter_missing_field_asymmetry(tmp_path: Path):
    '''フィールド不在時の filter 挙動を README の注記どおりに固定する。

    == は不在行を落とし、!= は残す。ただし値がリテラル 'None' の場合は
    不在値の文字列表現 'None' と一致してしまうため、!= でも落とされる
    (README の NOTE に記載の非対称性)。
    '''
    source = write_file(
        tmp_path / 'input.jsonl',
        '{"id": 1, "x": "0"}\n{"id": 2}\n',
    )
    def run(filter_expr: str) -> list[int]:
        output = tmp_path / 'out.jsonl'
        convert(
            input_files=[str(source)],
            output_file=str(output),
            list_actions=[filter_expr],
        )
        return [row['id'] for row in read_jsonl(output)]
    assert run('filter:x==0') == [1]
    assert run('filter:x!=0') == [2]
    assert run('filter:x!=None') == [1]

@pytest.mark.parametrize('operator,value,expected', [
    ('>', '15', ['bob', 'carol']),
    ('>=', '25', ['carol']),
    ('<', '15', ['alice']),
    ('<=', '20', ['alice', 'bob']),
])
def test_filter_comparison_operators(
    csv_file: Path,
    tmp_path: Path,
    operator: str,
    value: str,
    expected: list[str],
):
    """大小比較フィルタ (CLI 文字列形式) が機能する。"""
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=[f'filter:score{operator}{value}'],
    )
    assert [row['name'] for row in read_jsonl(output)] == expected

def test_filter_comparison_requires_numeric_values(
    csv_file: Path, tmp_path: Path,
):
    """大小比較に数値でない値が混ざった場合は、黙って比較せずエラーにする。

    異常データの検知が目的のため、文字列としての辞書順比較など
    別の基準に黙って切り替えることはしない。
    """
    output = tmp_path / 'out.jsonl'
    with pytest.raises(ValueError, match='requires numeric'):
        convert(
            input_files=[str(csv_file)],
            output_file=str(output),
            list_actions=['filter:name>3'],
        )

# --- cast アクション ----------------------------------------------------

def test_cast_existing_field(csv_file: Path, tmp_path: Path):
    '''存在するフィールドは指定の型に変換される。'''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['cast:score=score:as=int'],
        list_pick_columns=['id', 'score'],
    )
    assert read_jsonl(output)[0]['score'] == 10

def test_cast_missing_field_does_not_write_none_string(
    csv_file: Path, tmp_path: Path,
):
    '''
    回帰テスト: 存在しないフィールドへの as=str が文字列 'None' を
    書き込まないこと (無言のデータ破損)。
    '''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['cast:v=nosuch:as=str'],
        list_pick_columns=['id', 'v'],
    )
    for row in read_jsonl(output):
        assert 'v' not in row

def test_cast_missing_field_does_not_raise(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: required 指定の無い cast が、フィールド欠損だけを理由に
    処理全体を停止させないこと。
    '''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['cast:v=nosuch:as=int'],
        list_pick_columns=['id', 'v'],
    )
    assert len(read_jsonl(output)) == 3

def test_cast_missing_field_uses_default(csv_file: Path, tmp_path: Path):
    '''default 指定があれば欠損時に既定値が入る。

    回帰テスト: 以前は default が文字列のまま流れたため、
    as=int の default=0 で文字列 '0' が書き込まれていた。
    '''
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=['cast:v=nosuch:as=int,default=0'],
        list_pick_columns=['id', 'v'],
    )
    assert read_jsonl(output)[0]['v'] == 0

# --- YAML 設定ファイル経路 ----------------------------------------------

def test_assign_constant_bool_parses_false_as_false(
    csv_file: Path, tmp_path: Path,
):
    """assign-constant の type=bool で 'false' が False になる。

    回帰テスト: 以前は bool() で文字列を変換していたため、
    'false' や '0' も非空文字列として True になっていた。
    """
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        list_actions=[
            'assign-constant:ok=true:type=bool',
            'assign-constant:ng=false:type=bool',
            'assign-constant:zero=0:type=bool',
        ],
        list_pick_columns=['id', 'ok', 'ng', 'zero'],
    )
    rows = read_jsonl(output)
    assert all(row['ok'] is True for row in rows)
    assert all(row['ng'] is False for row in rows)
    assert all(row['zero'] is False for row in rows)

def test_config_assign_length(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: process.assign_length が AttributeError にならないこと。
    '''
    config = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  assign_length:\n'
        '    namelen: name\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id', 'namelen'],
    )
    assert read_jsonl(output)[0]['namelen'] == len('alice')

def test_config_assign_array(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: process.assign_array が TypeError にならず、
    かつアクションとして実行されること。
    '''
    config = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  assign_array:\n'
        '    arr:\n'
        '      - name\n'
        '      - note\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id', 'arr'],
    )
    assert read_jsonl(output)[0]['arr'] == ['alice', 'hello, world']

# --- その他のコマンド ---------------------------------------------------

def test_sort(csv_file: Path, tmp_path: Path):
    '''指定キーの降順で並べ替えられる。'''
    output = tmp_path / 'out.csv'
    sort(
        sort_keys=['score'],
        input_files=[str(csv_file)],
        output_file=str(output),
        reverse=True,
    )
    assert [row['score'] for row in read_csv(output)] == ['30', '20', '10']

def test_sort_numeric_option(tmp_path: Path):
    '''--numeric で数値順に並べ、既定では辞書順のままであること。

    CSV 等では全ての値が文字列のため、既定では '10' は '5' より先に
    並ぶ (辞書順)。数値としての順序が必要な場合は --numeric を使う。
    '''
    source = write_file(
        tmp_path / 'input.csv',
        'id,score\n1,10\n2,5\n3,20\n',
    )
    output = tmp_path / 'out.csv'
    sort(
        sort_keys=['score'],
        input_files=[str(source)],
        output_file=str(output),
    )
    assert [row['score'] for row in read_csv(output)] == ['10', '20', '5']
    sort(
        sort_keys=['score'],
        input_files=[str(source)],
        output_file=str(output),
        numeric=True,
    )
    assert [row['score'] for row in read_csv(output)] == ['5', '10', '20']

def test_sort_limit(tmp_path: Path):
    '''limit を指定すると先頭 N 行だけを並べ替えの対象にする。'''
    source = write_file(
        tmp_path / 'input.csv',
        'id,score\n1,10\n2,20\n3,30\n',
    )
    output = tmp_path / 'out.csv'
    sort(
        sort_keys=['score'],
        input_files=[str(source)],
        output_file=str(output),
        reverse=True,
        limit=2,
    )
    # 3行目は読み込まれないので、並べ替え対象は最初の2行だけ
    assert [row['score'] for row in read_csv(output)] == ['20', '10']

def test_sort_numeric_keeps_non_numeric_values_last(tmp_path: Path):
    '''数値として解釈できない値は、数値の後ろに文字列順で並ぶ。

    数値と文字列が混ざったキーでも TypeError で停止しない。
    '''
    source = write_file(
        tmp_path / 'input.jsonl',
        '{"id": 1, "score": "10"}\n'
        '{"id": 2, "score": "5"}\n'
        '{"id": 3, "score": "n/a"}\n',
    )
    output = tmp_path / 'out.csv'
    sort(
        sort_keys=['score'],
        input_files=[str(source)],
        output_file=str(output),
        numeric=True,
    )
    rows = read_csv(output)
    assert [row['score'] for row in rows] == ['5', '10', 'n/a']

def test_sort_empty_input_writes_empty_output(tmp_path: Path):
    '''空の入力でもエラーにせず空のファイルを出力する。

    convert と同様に、上流の filter で全行が除外された場合など、
    パイプラインの途中で入力が空になるケースを正常系として扱う。
    以前は ValueError で停止していたため、パイプラインの後続が
    sort だけの理由で止まることになる。
    '''
    source = write_file(tmp_path / 'input.csv', 'id,score\n')
    output = tmp_path / 'out.csv'
    sort(
        sort_keys=['id'],
        input_files=[str(source)],
        output_file=str(output),
    )
    assert output.exists()
    assert read_csv(output) == []

def test_compare(csv_file: Path, tmp_path: Path):
    '''値の変更・削除・追加がそれぞれ差分として検出される。'''
    modified = write_file(tmp_path / 'modified.csv', CSV_MODIFIED)
    output = tmp_path / 'diff.json'
    compare(
        path1=str(csv_file),
        path2=str(modified),
        output_path=str(output),
        query_keys=['id'],
    )
    diff = json.loads(output.read_text(encoding='utf-8'))
    assert len(diff) == 3
    assert diff[0]['diff'] == {'-score': '20', '+score': '25'}

def test_compare_tolerates_mixed_type_keys(tmp_path: Path):
    """キーに数値と文字列が混ざっても差分を取れる。

    回帰テスト: JSON 由来のデータでキーの型が混ざると
    sorted() が TypeError を出して処理全体が停止していた。
    """
    file1 = write_file(
        tmp_path / 'one.jsonl',
        '{"id": 1, "v": "a"}\n'
        '{"id": "x", "v": "b"}\n',
    )
    file2 = write_file(
        tmp_path / 'two.jsonl',
        '{"id": "x", "v": "b2"}\n'
        '{"id": 1, "v": "a"}\n',
    )
    output = tmp_path / 'diff.jsonl'
    compare(
        path1=str(file1),
        path2=str(file2),
        output_path=str(output),
        query_keys=['id'],
    )
    rows = read_jsonl(output)
    assert len(rows) == 1
    assert rows[0]['diff'] == {'-v': 'b', '+v': 'b2'}

def test_merge(csv_file: Path, tmp_path: Path):
    '''主キーが一致する行の値が修正ファイルの内容で更新される。'''
    modified = write_file(tmp_path / 'modified.csv', CSV_MODIFIED)
    output = tmp_path / 'merged.csv'
    merge(
        previous_files=[str(csv_file)],
        modification_files=[str(modified)],
        keys=['id'],
        ignore_not_found=True,
        output_base_data_file=str(output),
    )
    rows = {row['id']: row for row in read_csv(output)}
    assert rows['2']['score'] == '25'
    assert rows['3']['score'] == '30'

def test_aggregate(csv_file: Path, tmp_path: Path):
    '''行数とカラムごとの変種数が集計される。'''
    output = tmp_path / 'agg.json'
    aggregate(input_files=[str(csv_file)], output_file=str(output))
    result = json.loads(output.read_text(encoding='utf-8'))
    assert result['num_rows'] == 3
    assert result['aggregated']['name']['num_variations'] == 3

def test_merge_matches_keys_across_types(tmp_path: Path):
    '''キーが数値 (JSON) と文字列 (CSV) でも照合できる。

    回帰テスト: 以前は照合キーを生値で比較していたため、
    SQLite 由来の int キーと Excel 由来の str キーが一致せず、
    README の dbq 例のような形式混在パイプラインが
    key not found で停止していた。
    '''
    source = write_file(
        tmp_path / 'base.jsonl',
        '{"id": 1, "score": "10"}\n{"id": 2, "score": "20"}\n',
    )
    modified = write_file(tmp_path / 'mod.csv', 'id,score\n1,15\n')
    output = tmp_path / 'merged.jsonl'
    merge(
        previous_files=[str(source)],
        modification_files=[str(modified)],
        keys=['id'],
        output_modified_data_file=str(output),
    )
    rows = read_jsonl(output)
    assert len(rows) == 1
    assert rows[0]['score'] == '15'

def test_merge_keeps_zero_padded_keys_distinct(tmp_path: Path):
    '''文字列キー同士は従来どおり厳密に照合される ('01' と '1' は別)。'''
    source = write_file(tmp_path / 'base.jsonl', '{"id": "01", "score": "1"}\n')
    modified = write_file(tmp_path / 'mod.csv', 'id,score\n1,15\n')
    with pytest.raises(ValueError, match='key not found'):
        merge(
            previous_files=[str(source)],
            modification_files=[str(modified)],
            keys=['id'],
        )

def test_compare_prints_nothing_to_standard_output(csv_file: Path, tmp_path: Path):
    '''回帰テスト: compare の読み込みのメッセージが標準出力に出ないこと。'''
    completed = run_tabpro(
        'compare', csv_file.name, csv_file.name,
        '--query', 'id', '--output', 'diff.csv', cwd=tmp_path,
    )
    assert completed.stdout == ''
    assert 'Loading CSV data' in completed.stderr

def test_compare_matches_keys_across_types(tmp_path: Path):
    '''compare でも数値キーと文字列キーが照合できる。'''
    source = write_file(tmp_path / 'old.jsonl', '{"id": 1, "score": "10"}\n')
    modified = write_file(tmp_path / 'new.csv', 'id,score\n1,20\n')
    output = tmp_path / 'diff.json'
    compare(
        path1=str(source),
        path2=str(modified),
        output_path=str(output),
        query_keys=['id'],
        compare_keys=['score'],
    )
    diff = json.loads(output.read_text(encoding='utf-8'))
    assert len(diff) == 1
    assert diff[0]['diff'] == {'-score': '10', '+score': '20'}

# --- aggregate: カウント表示のしきい値 -------------------------------------

def test_aggregate_count_threshold_is_respected(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: --show-count-threshold で指定した値が
    全件表示とサマリー表示の切り替えに反映されること。

    以前は引数が接続されておらず、CLI で指定しても無言の
    no-op になっていた。
    '''
    # NOTE: score は 10 / 20 / 30 の3変種
    output_below = tmp_path / 'below.json'
    aggregate(
        input_files=[str(csv_file)],
        output_file=str(output_below),
        show_count_threshold=5,
    )
    result = json.loads(output_below.read_text(encoding='utf-8'))
    # NOTE: しきい値以下なので全件の count が出る
    assert 'count' in result['aggregated']['score']

    output_above = tmp_path / 'above.json'
    aggregate(
        input_files=[str(csv_file)],
        output_file=str(output_above),
        show_count_threshold=2,
    )
    result = json.loads(output_above.read_text(encoding='utf-8'))
    # NOTE: しきい値超過なので上位だけのサマリーになる
    assert 'count_top10' in result['aggregated']['score']
    assert 'count' not in result['aggregated']['score']

# --- aggregate: ファイル別の列構成比較 -----------------------------------

def test_normalize_column_name():
    """大文字小文字・全半角・前後空白の違いが吸収される。"""
    assert normalize_column_name('Comment') == normalize_column_name('comment')
    assert normalize_column_name(' id ') == normalize_column_name('id')
    assert normalize_column_name('ＩＤ') == normalize_column_name('id')
    # NOTE: 意味が同じでも綴りが違うものは別扱い (曖昧一致はしない)
    assert normalize_column_name('label') != normalize_column_name('ラベル')

def test_compare_file_columns_detects_missing_and_extra():
    """半数以上のファイルにある列を基準に、欠落列と余剰列が検出される。"""
    result = compare_file_columns(OrderedDict([
        ('a.csv', ['id', 'label', 'comment']),
        ('b.csv', ['id', 'label']),
        ('c.csv', ['id', 'label', 'comment', 'memo']),
    ]))
    assert result['expected_columns'] == ['id', 'label', 'comment']
    assert result['missing'] == {'b.csv': ['comment']}
    assert result['extra'] == {'c.csv': ['memo']}

def test_compare_file_columns_detects_name_variants():
    """綴り揺れの候補が列挙される。"""
    result = compare_file_columns(OrderedDict([
        ('a.csv', ['id', 'comment']),
        ('b.csv', ['id', 'Comment']),
    ]))
    assert result['name_variants'] == [['comment', 'Comment']]

def test_compare_file_columns_without_anomalies():
    """全ファイルの列構成が同一なら何も報告されない。"""
    result = compare_file_columns(OrderedDict([
        ('a.csv', ['id', 'name']),
        ('b.csv', ['id', 'name']),
    ]))
    assert result['missing'] == {}
    assert result['extra'] == {}
    assert result['name_variants'] == []
    assert result['expected_columns'] == ['id', 'name']

def test_aggregate_compare_columns(tmp_path: Path):
    """--compare-columns の結果がレポートに含まれる。"""
    a = write_file(tmp_path / 'a.csv', 'id,label,comment\n1,x,ok\n')
    b = write_file(tmp_path / 'b.csv', 'id,label,Comment\n2,y,ng\n')
    c = write_file(tmp_path / 'c.csv', 'id,label,comment\n3,z,ok\n')
    output = tmp_path / 'agg.json'
    aggregate(
        input_files=[str(a), str(b), str(c)],
        output_file=str(output),
        compare_columns=True,
    )
    result = json.loads(output.read_text(encoding='utf-8'))
    comparison = result['column_comparison']
    assert comparison['expected_columns'] == ['id', 'label', 'comment']
    assert comparison['missing'] == {str(b): ['comment']}
    assert comparison['extra'] == {str(b): ['Comment']}
    assert comparison['name_variants'] == [['comment', 'Comment']]
    assert comparison['matrix'][str(a)]['comment'] is True
    assert comparison['matrix'][str(b)]['comment'] is False

def test_aggregate_without_compare_columns_keeps_output_format(
    csv_file: Path, tmp_path: Path,
):
    """既定では従来どおりの出力形式が保たれる。"""
    output = tmp_path / 'agg.json'
    aggregate(input_files=[str(csv_file)], output_file=str(output))
    result = json.loads(output.read_text(encoding='utf-8'))
    assert list(result.keys()) == ['num_rows', 'aggregated']

def test_aggregate_compare_columns_with_empty_file(tmp_path: Path):
    """行が1件も無いファイルも比較対象に含まれる。"""
    a = write_file(tmp_path / 'a.csv', 'id,name\n1,alice\n')
    empty = write_file(tmp_path / 'empty.csv', 'id,name\n')
    output = tmp_path / 'agg.json'
    aggregate(
        input_files=[str(a), str(empty)],
        output_file=str(output),
        compare_columns=True,
    )
    comparison = json.loads(output.read_text(encoding='utf-8'))['column_comparison']
    assert comparison['files'] == [str(a), str(empty)]
    assert comparison['missing'] == {str(empty): ['id', 'name']}

# --- validate: スキーマ検査 ----------------------------------------------

SPEC_SAMPLE = """
columns:
  id:
    required: true
    type: int
    pattern: '^[0-9]{4}$'
  label:
    required: true
    enum: [positive, negative, neutral]
  comment:
    required: false
"""

VALIDATE_SAMPLE = (
    'id,label,comment\n'
    '0001,positive,ok\n'      # 適合
    'abc,positive,\n'         # id が型・正規表現の両方に違反
    '0002,POSITIVE,x\n'       # label が許容値に無い
    '0003,,y\n'               # label が必須なのに空
    '12,neutral,z\n'          # id は整数だが桁数が合わない
)

@pytest.fixture
def schema_file(tmp_path: Path) -> Path:
    """標準的なスキーマファイル。"""
    return write_file(tmp_path / 'spec.yaml', SPEC_SAMPLE)

def test_load_schema(schema_file: Path):
    """スキーマが定義順どおりに読み込まれる。"""
    schema = load_schema(str(schema_file))
    assert [c.name for c in schema.columns] == ['id', 'label', 'comment']
    assert schema.columns[0].required is True
    assert schema.columns[0].checks == [
        ('type', 'int'), ('pattern', '^[0-9]{4}$'),
    ]
    assert schema.columns[2].required is False

@pytest.mark.parametrize(
    'content, reason',
    [
        ('columns:\n  id:\n    nosuchrule: true\n', '未対応の規則'),
        ('columns:\n  id:\n    type: complex\n', '未対応の型'),
        ('columns:\n  id:\n    enum: positive\n', 'enum がリストでない'),
        ('columns:\n  id:\n    required: yes_please\n', 'required が真偽値でない'),
        ('columns: []\n', 'columns がマッピングでない'),
        ('foo: bar\n', 'columns が無い'),
    ],
)
def test_load_schema_rejects_bad_definitions(
    tmp_path: Path, content: str, reason: str,
):
    """スキーマ自体の誤りは検査開始前に明示的なエラーになる。"""
    path = write_file(tmp_path / 'spec.yaml', content)
    with pytest.raises(SchemaError):
        load_schema(str(path))

def test_load_schema_rejects_non_yaml(tmp_path: Path):
    """YAML 以外のスキーマファイルは受け付けない。"""
    path = write_file(tmp_path / 'spec.json', '{}')
    with pytest.raises(SchemaError):
        load_schema(str(path))

def test_validate_row_accepts_valid_row(schema_file: Path):
    """仕様を満たす行には違反が出ない。"""
    schema = load_schema(str(schema_file))
    row = Row.from_dict({'id': '0001', 'label': 'positive', 'comment': 'ok'})
    assert validate_row(row, schema) == []

def test_validate_row_reports_every_failing_rule(schema_file: Path):
    """1つの値が複数の規則に違反する場合、全て報告される。"""
    schema = load_schema(str(schema_file))
    row = Row.from_dict({'id': 'abc', 'label': 'positive'})
    violations = validate_row(row, schema)
    assert [(v['column'], v['rule']) for v in violations] == [
        ('id', 'type'), ('id', 'pattern'),
    ]

def test_validate_row_required_stops_further_checks(schema_file: Path):
    """必須項目が空のとき、違反は required の1件に絞られる。"""
    schema = load_schema(str(schema_file))
    row = Row.from_dict({'id': '', 'label': 'positive'})
    violations = validate_row(row, schema)
    assert [(v['column'], v['rule']) for v in violations] == [('id', 'required')]

def test_validate_row_skips_checks_for_empty_optional(tmp_path: Path):
    """任意項目が空なら、型などの検査は行われない。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  score:\n    required: false\n    type: int\n',
    )
    schema = load_schema(str(path))
    assert validate_row(Row.from_dict({'score': ''}), schema) == []
    assert validate_row(Row.from_dict({}), schema) == []
    # NOTE: 値があるなら任意項目でも検査される
    assert len(validate_row(Row.from_dict({'score': 'x'}), schema)) == 1

def test_validate_type_rule_distinguishes_bool_from_int(tmp_path: Path):
    """bool は int としては扱わない。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  flag:\n    required: true\n    type: int\n',
    )
    schema = load_schema(str(path))
    assert len(validate_row(Row.from_dict({'flag': True}), schema)) == 1
    assert validate_row(Row.from_dict({'flag': 3}), schema) == []

def test_validate_separates_valid_and_invalid_rows(
    schema_file: Path, tmp_path: Path,
):
    """適合行と違反行がそれぞれの出力先に振り分けられる。"""
    source = write_file(tmp_path / 'in.csv', VALIDATE_SAMPLE)
    valid = tmp_path / 'valid.jsonl'
    invalid = tmp_path / 'invalid.jsonl'
    result = validate(
        input_files=[str(source)],
        schema_path=str(schema_file),
        output_valid=str(valid),
        output_invalid=str(invalid),
    )
    assert (result.num_rows, result.num_valid, result.num_invalid) == (5, 1, 4)
    assert result.ok is False
    assert [row['id'] for row in read_jsonl(valid)] == ['0001']
    assert [row['id'] for row in read_jsonl(invalid)] == \
        ['abc', '0002', '0003', '12']

def test_validate_attaches_violations_to_invalid_rows(
    schema_file: Path, tmp_path: Path,
):
    """違反行には理由が __violations__ として付与される。"""
    source = write_file(tmp_path / 'in.csv', VALIDATE_SAMPLE)
    invalid = tmp_path / 'invalid.jsonl'
    validate(
        input_files=[str(source)],
        schema_path=str(schema_file),
        output_invalid=str(invalid),
    )
    rows = read_jsonl(invalid)
    assert rows[0]['__violations__'] == [
        {'column': 'id', 'rule': 'type',
         'expected': 'int', 'actual': 'abc'},
        {'column': 'id', 'rule': 'pattern',
         'expected': '^[0-9]{4}$', 'actual': 'abc'},
    ]

def test_validate_does_not_touch_valid_rows(
    schema_file: Path, tmp_path: Path,
):
    """適合行に __violations__ は付かない。"""
    source = write_file(tmp_path / 'in.csv', VALIDATE_SAMPLE)
    valid = tmp_path / 'valid.jsonl'
    validate(
        input_files=[str(source)],
        schema_path=str(schema_file),
        output_valid=str(valid),
    )
    assert '__violations__' not in read_jsonl(valid)[0]

def test_validate_report_records_the_source_location(
    schema_file: Path, tmp_path: Path,
):
    """レポートから、どのファイルの何行目かを辿れる。"""
    source = write_file(tmp_path / 'in.csv', VALIDATE_SAMPLE)
    report = tmp_path / 'report.json'
    validate(
        input_files=[str(source)],
        schema_path=str(schema_file),
        report_file=str(report),
    )
    records = json.loads(report.read_text(encoding='utf-8'))
    assert len(records) == 5
    assert records[0]['file'] == str(source)
    assert records[0]['row_index'] == 1

def test_validate_ok_when_every_row_satisfies_the_schema(
    schema_file: Path, tmp_path: Path,
):
    """全行が適合すれば ok になる。"""
    source = write_file(
        tmp_path / 'in.csv', 'id,label,comment\n0001,positive,ok\n',
    )
    result = validate(
        input_files=[str(source)], schema_path=str(schema_file),
    )
    assert result.ok is True
    assert result.violations == []

def test_validate_rejects_unwritable_output_before_reading(
    schema_file: Path, tmp_path: Path,
):
    """書き出せない出力形式は、読み込みを始める前に弾かれる。"""
    source = write_file(tmp_path / 'in.csv', VALIDATE_SAMPLE)
    with pytest.raises(ValueError):
        validate(
            input_files=[str(source)],
            schema_path=str(schema_file),
            report_file=str(tmp_path / 'report.txt'),
        )

def make_validate_args(
    input_files: list[str],
    schema_path: str,
) -> argparse.Namespace:
    """validate コマンドの run() に渡す argparse.Namespace を組み立てる。"""
    return argparse.Namespace(
        input_files=input_files,
        schema=schema_path,
        output_valid=None,
        output_invalid=None,
        report=None,
        verbose=False,
        sheet=None,
        all_sheets=False,
        limit=None,
        encoding=None,
        no_warnings=False,
    )

def test_validate_run_exit_codes(
    schema_file: Path, tmp_path: Path,
):
    '''validate コマンド run() の終了コード契約を検証する。

    成功=0 / 違反あり=1 / 実行不能=2。シェルや CI から扱えるように
    するための契約 (NOTE コメント) なので、ここで固定しておく。
    '''
    from tabpro.commands.validate_tables import run

    # NOTE: 全行が適合する入力 → 終了コード 0
    source = write_file(
        tmp_path / 'ok.csv', 'id,label,comment\n0001,positive,ok\n',
    )
    with pytest.raises(SystemExit) as exc_info:
        run(make_validate_args([str(source)], str(schema_file)))
    assert exc_info.value.code == 0

    # NOTE: 違反行を含む入力 → 終了コード 1
    violating = write_file(tmp_path / 'violating.csv', VALIDATE_SAMPLE)
    with pytest.raises(SystemExit) as exc_info:
        run(make_validate_args([str(violating)], str(schema_file)))
    assert exc_info.value.code == 1

    # NOTE: スキーマファイルが存在しない → 終了コード 2
    with pytest.raises(SystemExit) as exc_info:
        run(make_validate_args(
            [str(source)], str(tmp_path / 'missing.yaml'),
        ))
    assert exc_info.value.code == 2

# --- validate: unique / max_length / unknown_columns ---------------------

def test_max_length_rule(tmp_path: Path):
    """文字数の上限を超えた値が違反として検出される。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  comment:\n    required: true\n    max_length: 5\n',
    )
    schema = load_schema(str(path))
    assert validate_row(Row.from_dict({'comment': '12345'}), schema) == []
    violations = validate_row(Row.from_dict({'comment': '123456'}), schema)
    assert [(v['column'], v['rule']) for v in violations] == \
        [('comment', 'max_length')]

@pytest.mark.parametrize('param', ['five', 3.5, True, -1])
def test_max_length_rejects_bad_parameter(tmp_path: Path, param):
    """max_length に整数以外を書いたらスキーマの誤りとして弾かれる。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        f'columns:\n  comment:\n    max_length: {param}\n',
    )
    with pytest.raises(SchemaError):
        load_schema(str(path))

def test_unique_reports_only_later_occurrences(tmp_path: Path):
    """
    重複のうち2件目以降を違反とする。

    最初の出現を適合とすることで、差し戻す対象が一意に決まる。
    """
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n    unique: true\n',
    )
    source = write_file(tmp_path / 'in.csv', 'id\n1\n2\n1\n1\n')
    report = tmp_path / 'report.json'
    result = validate(
        input_files=[str(source)],
        schema_path=str(schema_path),
        report_file=str(report),
    )
    assert result.num_invalid == 2
    records = json.loads(report.read_text(encoding='utf-8'))
    assert [r['row_index'] for r in records] == [2, 3]

def test_unique_spans_all_input_files_by_default(tmp_path: Path):
    """既定の unique は入力ファイル全体を通じて判定される。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n    unique: true\n',
    )
    a = write_file(tmp_path / 'a.csv', 'id\n1\n2\n')
    b = write_file(tmp_path / 'b.csv', 'id\n2\n3\n')
    report = tmp_path / 'report.json'
    result = validate(
        input_files=[str(a), str(b)],
        schema_path=str(schema_path),
        report_file=str(report),
    )
    assert result.num_invalid == 1
    records = json.loads(report.read_text(encoding='utf-8'))
    assert records[0]['file'] == str(b)
    assert records[0]['actual'] == '2'

def test_unique_per_file_is_scoped_to_each_file(tmp_path: Path):
    """unique: per_file ではファイルをまたいだ重複を違反としない。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        "columns:\n  'no':\n    required: true\n    unique: per_file\n",
    )
    a = write_file(tmp_path / 'a.csv', 'no\n1\n2\n')
    b = write_file(tmp_path / 'b.csv', 'no\n1\n1\n')
    result = validate(
        input_files=[str(a), str(b)],
        schema_path=str(schema_path),
    )
    # NOTE: b.csv 内での重複1件のみ。a.csv との重複は対象外。
    assert result.num_invalid == 1

def test_unique_rejects_bad_scope(tmp_path: Path):
    """unique に未対応の値を書いたらスキーマの誤りとして弾かれる。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    unique: per_batch\n',
    )
    with pytest.raises(SchemaError):
        load_schema(str(path))

def test_unique_false_disables_the_check(tmp_path: Path):
    """unique: false は検査しないことを意味する。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n    unique: false\n',
    )
    schema = load_schema(str(path))
    assert schema.columns[0].checks == []

def test_unknown_columns_warn_is_not_a_violation(tmp_path: Path):
    """既定の warn では、未定義の列があっても違反にはしない。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml', 'columns:\n  id:\n    required: true\n',
    )
    source = write_file(tmp_path / 'in.csv', 'id,memo\n1,m\n2,m\n')
    result = validate(
        input_files=[str(source)], schema_path=str(schema_path),
    )
    assert result.ok is True
    assert result.unknown_columns == {'memo': 2}

def test_unknown_columns_error_is_a_violation(tmp_path: Path):
    """error では、未定義の列が違反として報告される。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n'
        'unknown_columns: error\n',
    )
    source = write_file(tmp_path / 'in.csv', 'id,memo\n1,m\n')
    invalid = tmp_path / 'invalid.jsonl'
    result = validate(
        input_files=[str(source)],
        schema_path=str(schema_path),
        output_invalid=str(invalid),
    )
    assert result.ok is False
    assert read_jsonl(invalid)[0]['__violations__'] == [{
        'column': 'memo',
        'rule': 'unknown_column',
        'expected': 'a column defined in the schema',
        'actual': 'memo',
    }]

def test_unknown_columns_ignore_says_nothing(tmp_path: Path):
    """ignore では、未定義の列を記録すらしない。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n'
        'unknown_columns: ignore\n',
    )
    source = write_file(tmp_path / 'in.csv', 'id,memo\n1,m\n')
    result = validate(
        input_files=[str(source)], schema_path=str(schema_path),
    )
    assert result.ok is True
    assert result.unknown_columns == {}

def test_unknown_columns_accepts_nested_children(tmp_path: Path):
    """スキーマが親を定義していれば、ネストした子は未定義扱いにしない。"""
    schema_path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  nested:\n    required: false\n'
        'unknown_columns: error\n',
    )
    source = write_file(
        tmp_path / 'in.jsonl', '{"nested": {"k": "v"}}\n',
    )
    result = validate(
        input_files=[str(source)], schema_path=str(schema_path),
    )
    assert result.ok is True

def test_schema_rejects_column_name_read_as_boolean(tmp_path: Path):
    """
    YAML が真偽値と解釈する列名は、黙って化けずにエラーになる。

    no / No / on / off などは引用符が無いと真偽値になり、
    さらに no と No は同じ False に潰れて定義が合流してしまう。
    """
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  no:\n    required: true\n',
    )
    with pytest.raises(SchemaError, match='boolean'):
        load_schema(str(path))

def test_schema_accepts_quoted_column_name(tmp_path: Path):
    """引用符を付ければ、そのままの列名として扱われる。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        "columns:\n  'no':\n    required: true\n",
    )
    schema = load_schema(str(path))
    assert [c.name for c in schema.columns] == ['no']

def test_unknown_columns_rejects_bad_mode(tmp_path: Path):
    """unknown_columns に未対応の値を書いたら弾かれる。"""
    path = write_file(
        tmp_path / 'spec.yaml',
        'columns:\n  id:\n    required: true\n'
        'unknown_columns: explode\n',
    )
    with pytest.raises(SchemaError):
        load_schema(str(path))

# --- データベースを入力とする (.dbq) -------------------------------------

def write_database(path: Path) -> Path:
    """テスト用の SQLite データベースを作成する。"""
    import sqlite3
    connection = sqlite3.connect(path)
    try:
        connection.execute(
            'CREATE TABLE customers (id TEXT, name TEXT, status TEXT)'
        )
        connection.executemany(
            'INSERT INTO customers VALUES (?,?,?)',
            [
                ('0001', 'alice', 'active'),
                ('0002', 'bob', 'inactive'),
                ('0003', 'carol', 'active'),
            ],
        )
        connection.commit()
    finally:
        connection.close()
    return path

@pytest.fixture
def database(tmp_path: Path) -> Path:
    """顧客表を持つ SQLite データベース。"""
    return write_database(tmp_path / 'master.db')

def write_dbq(path: Path, url: str, query: str) -> Path:
    """.dbq ファイルを作成する。"""
    return write_file(path, f'url: {url}\nquery: |\n  {query}\n')

def test_dbq_is_read_like_any_other_input(database: Path, tmp_path: Path):
    """データベースの問い合わせ結果を、ファイルと同じように読み込める。"""
    source = write_dbq(
        tmp_path / 'master.dbq',
        f'sqlite:///{database}',
        "SELECT id, name FROM customers WHERE status = 'active'",
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output) == [
        {'id': '0001', 'name': 'alice'},
        {'id': '0003', 'name': 'carol'},
    ]

def test_dbq_can_be_the_base_of_a_merge(database: Path, tmp_path: Path):
    """マスタを merge の突合対象として直接指定できる。"""
    source = write_dbq(
        tmp_path / 'master.dbq',
        f'sqlite:///{database}',
        'SELECT id, name, status FROM customers',
    )
    corrections = write_file(
        tmp_path / 'fix.csv', 'id,status\n0002,active\n',
    )
    output = tmp_path / 'merged.jsonl'
    merge(
        previous_files=[str(source)],
        modification_files=[str(corrections)],
        keys=['id'],
        output_base_data_file=str(output),
    )
    rows = {row['id']: row for row in read_jsonl(output)}
    assert rows['0002']['status'] == 'active'
    assert rows['0001']['status'] == 'active'

def test_dbq_expands_environment_variables(
    database: Path, tmp_path: Path, monkeypatch,
):
    """URL 中の ${VAR} が環境変数で置換される。"""
    monkeypatch.setenv('TABPRO_TEST_DB_DIR', str(database.parent))
    source = write_dbq(
        tmp_path / 'master.dbq',
        'sqlite:///${TABPRO_TEST_DB_DIR}/master.db',
        'SELECT id FROM customers',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert len(read_jsonl(output)) == 3

def test_dbq_rejects_undefined_environment_variable(tmp_path: Path):
    """
    未定義の環境変数はエラーになる。

    そのまま残すと、パスワードが '${VAR}' のまま接続を試みることになり、
    原因の分かりにくい認証失敗になる。
    """
    source = write_dbq(
        tmp_path / 'master.dbq',
        'sqlite:///${TABPRO_NOT_SET_ANYWHERE}/x.db',
        'SELECT 1',
    )
    with pytest.raises(QuerySpecError, match='Environment variable'):
        load_query_spec(str(source))

@pytest.mark.parametrize(
    'query',
    [
        'DELETE FROM customers',
        'UPDATE customers SET name = "x"',
        'DROP TABLE customers',
        'INSERT INTO customers VALUES (1, 2, 3)',
    ],
)
def test_dbq_rejects_write_queries(tmp_path: Path, query: str):
    """書き込みを行うクエリは入口で断られる。"""
    source = write_dbq(tmp_path / 'q.dbq', 'sqlite:///x.db', query)
    with pytest.raises(QuerySpecError, match='read-only'):
        load_query_spec(str(source))

def test_dbq_rejects_a_write_hidden_behind_a_comment(tmp_path: Path):
    """コメントで SELECT に見せかけた書き込みも断られる。"""
    source = write_file(
        tmp_path / 'q.dbq',
        'url: sqlite:///x.db\n'
        'query: |\n'
        '  -- SELECT\n'
        '  DROP TABLE customers\n',
    )
    with pytest.raises(QuerySpecError, match='read-only'):
        load_query_spec(str(source))

def test_dbq_rejects_multiple_statements(tmp_path: Path):
    """複数の命令を並べることはできない。"""
    source = write_dbq(
        tmp_path / 'q.dbq', 'sqlite:///x.db',
        'SELECT 1; DROP TABLE customers',
    )
    with pytest.raises(QuerySpecError, match='single statement'):
        load_query_spec(str(source))

def test_dbq_allows_with_clause(database: Path, tmp_path: Path):
    """WITH で始まるクエリは読み取りとして許される。"""
    source = write_dbq(
        tmp_path / 'q.dbq', f'sqlite:///{database}',
        'WITH a AS (SELECT * FROM customers) SELECT id FROM a',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert len(read_jsonl(output)) == 3

def test_dbq_allows_a_trailing_semicolon(database: Path, tmp_path: Path):
    """末尾のセミコロンは許される。"""
    source = write_dbq(
        tmp_path / 'q.dbq', f'sqlite:///{database}',
        'SELECT id FROM customers;',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert len(read_jsonl(output)) == 3

@pytest.mark.parametrize(
    'content',
    [
        'url: sqlite:///x.db\n',
        'query: SELECT 1\n',
        'just a string\n',
        'url: 1\nquery: SELECT 1\n',
    ],
)
def test_dbq_rejects_incomplete_specifications(tmp_path: Path, content: str):
    """url と query が揃っていない .dbq は拒否される。"""
    source = write_file(tmp_path / 'q.dbq', content)
    with pytest.raises(QuerySpecError):
        load_query_spec(str(source))

def test_dbq_missing_database_file(tmp_path: Path):
    """存在しないデータベースは、そう分かる形で失敗する。"""
    source = write_dbq(
        tmp_path / 'q.dbq', f'sqlite:///{tmp_path}/nosuch.db', 'SELECT 1',
    )
    with pytest.raises(FileNotFoundError):
        convert(
            input_files=[str(source)],
            output_file=str(tmp_path / 'out.jsonl'),
        )

def test_dbq_masks_credentials_in_the_url():
    """ログに出す URL から認証情報が伏せられる。"""
    assert mask_url('postgresql://user:secret@host:5432/db') == \
        'postgresql://***@host:5432/db'
    assert mask_url('sqlite:///master.db') == 'sqlite:///master.db'

def test_dbq_reports_a_missing_sqlalchemy(tmp_path: Path, monkeypatch):
    """SQLAlchemy が無い場合、何を入れればよいかが示される。"""
    import builtins
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == 'sqlalchemy':
            raise ImportError('no sqlalchemy')
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, '__import__', fake_import)
    with pytest.raises(QuerySpecError, match=r'tabpro\[sql\]'):
        list(iter_sqlalchemy_rows('postgresql://host/db', 'SELECT 1'))

def test_sqlalchemy_path_reads_the_same_rows(database: Path):
    """
    SQLAlchemy 経路も同じ結果を返す。

    sqlite URL を用いることで、サーバーを立てずに検証する。
    """
    pytest.importorskip('sqlalchemy')
    results = [
        (columns, list(rows))
        for columns, rows in iter_sqlalchemy_rows(
            f'sqlite:///{database}', 'SELECT id, name FROM customers',
        )
    ]
    assert results[0][0] == ['id', 'name']
    assert results[0][1][0] == ('0001', 'alice')

# --- JSON のエスケープ ---------------------------------------------------

def test_valid_json_escapes_survive(tmp_path: Path):
    r"""
    回帰テスト: 正しい JSON のエスケープが壊されないこと。

    以前は \n, \", \\ 以外のバックスラッシュを無条件に二重化していたため、
    \t や \uXXXX が文字列リテラルとして壊れていた。
    """
    original = {
        'tab': 'a\tb',
        'cr': 'x\ry',
        'backslash': 'C:\\path',
        'newline': 'p\nq',
        'slash': 'a/b',
    }
    # NOTE: ensure_ascii の既定 (True) では非 ASCII が \uXXXX になる
    source = write_file(
        tmp_path / 'in.jsonl', json.dumps(original) + '\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output)[0] == original

def test_non_ascii_written_as_unicode_escapes_survives(tmp_path: Path):
    r"""
    回帰テスト: \uXXXX で書かれた非 ASCII 文字が壊されないこと。

    json.dumps は既定で非 ASCII を \uXXXX にするため、一般的なツールが
    出力した日本語を含む JSON がことごとく壊れていた。
    """
    original = {'label': '肯定的', 'comment': 'とても良い'}
    source = write_file(
        tmp_path / 'in.jsonl',
        json.dumps(original, ensure_ascii=True) + '\n',
    )
    assert '\\u' in source.read_text(encoding='utf-8')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output)[0] == original

def test_malformed_json_is_still_recovered(tmp_path: Path):
    """エスケープされていないバックスラッシュを含む JSON は救済される。"""
    source = write_file(
        tmp_path / 'in.jsonl', '{"path": "C:\\xyz\\dir", "ok": 1}\n',
    )
    # NOTE: 標準の json では読めないことを確かめておく
    with pytest.raises(json.JSONDecodeError):
        json.loads(source.read_text(encoding='utf-8'))
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output)[0] == {'path': 'C:\\xyz\\dir', 'ok': 1}

def test_unrecoverable_json_still_raises(tmp_path: Path):
    """救済しても読めない JSON は、そのままエラーになる。"""
    source = write_file(tmp_path / 'in.jsonl', '{"a": }\n')
    with pytest.raises(json.JSONDecodeError):
        convert(
            input_files=[str(source)],
            output_file=str(tmp_path / 'out.jsonl'),
        )

def test_escape_json_leaves_valid_escapes_alone():
    """救済関数そのものが、正しいエスケープに手を触れないこと。"""
    for text in [
        r'{"a": "b\tc"}',
        r'{"a": "b\u3042c"}',
        r'{"a": "b\\c"}',
        r'{"a": "b\/c"}',
        r'{"a": "b\rc"}',
    ]:
        assert escape_json(text) == text
    # NOTE: 不正なエスケープのみが二重化される
    assert escape_json(r'{"a": "b\xc"}') == r'{"a": "b\\xc"}'

# --- omit と Row.pop -----------------------------------------------------

def test_omit_does_not_remove_columns_with_the_same_prefix(tmp_path: Path):
    """
    回帰テスト: omit が、名前の先頭が一致するだけの列を巻き込まないこと。

    フラット表現の削除が前方一致だったため、omit:x が xx や xyz まで
    消していた。フラット表現を使う CSV / TSV / Excel でのみ現れていた。
    """
    source = write_file(tmp_path / 'in.csv', 'id,x,xx,xyz\n1,a,b,c\n')
    output = tmp_path / 'out.csv'
    convert(
        input_files=[str(source)],
        output_file=str(output),
        list_actions=['omit:x'],
    )
    assert read_csv(output) == [{'id': '1', 'xx': 'b', 'xyz': 'c'}]

def test_omit_nested_key_does_not_remove_siblings(tmp_path: Path):
    """ネストしたキーの omit も、名前が似ただけの列を巻き込まない。"""
    source = write_file(
        tmp_path / 'in.jsonl', '{"a": {"b": 1}, "ab": 2, "c": 3}\n',
    )
    output = tmp_path / 'out.csv'
    convert(
        input_files=[str(source)],
        output_file=str(output),
        list_actions=['omit:a.b'],
    )
    assert read_csv(output) == [{'ab': '2', 'c': '3'}]

def test_row_pop_follows_the_mapping_contract():
    """Row.pop は Mapping の契約どおり、値そのものを返す。

    以前は (値, 見つかったか) のタプルを返しており、
    Mapping.pop として利用した場合に契約から外れた API だった。
    """
    row = Row.from_dict({'x': 1, 'z': 4})
    assert row.pop('x') == 1
    assert row.pop('missing', 'd') == 'd'
    assert dict(row.items()) == {'z': 4}

def test_row_pop_found_returns_value_and_found():
    """Row.pop_found が値と見つかったかの組を返し、子孫だけを取り除く。"""
    row = Row.from_dict({'x': 1, 'xx': 2, 'x.y': 3, 'z': 4})
    value, found = row.pop_found('x')
    assert found is True
    assert dict(row.items()) == {'xx': 2, 'z': 4}
    value, found = row.pop_found('missing')
    assert found is False
    assert value is None

def test_row_iteration_and_len_exclude_staging():
    """dict(row) と row.keys() が一致する (Mapping の契約)。

    以前は __iter__ と __len__ が staging 込みで、
    keys() / items() は staging 除外という不整合な状態だった。
    """
    row = Row.from_dict({'a': 1, 'b': 2})
    row.staging['c'] = 3
    assert list(row) == ['a', 'b']
    assert list(row.keys()) == ['a', 'b']
    assert len(row) == 2
    assert dict(row) == {'a': 1, 'b': 2}
    assert dict(row.items()) == {'a': 1, 'b': 2}

# --- merge: 行ごとに異なる列 ---------------------------------------------

def test_merge_applies_the_fields_present_in_each_row(tmp_path: Path):
    """
    回帰テスト: 修正ファイルの行ごとに列が異なっても取りこぼさないこと。

    以前はマージ対象の列を最初の1行から決めて使い回していたため、
    手作業で編集された表や作業者ごとに異なるファイルでは、
    最初の行に無い列の修正が無言で失われていた。
    """
    base = write_file(
        tmp_path / 'base.jsonl',
        '{"id": "1", "score": "10", "note": "x"}\n'
        '{"id": "2", "score": "20", "note": "y"}\n',
    )
    corrections = write_file(
        tmp_path / 'fix.jsonl',
        '{"id": "1", "score": "99"}\n'
        '{"id": "2", "note": "UPDATED"}\n',
    )
    output = tmp_path / 'merged.jsonl'
    merge(
        previous_files=[str(base)],
        modification_files=[str(corrections)],
        keys=['id'],
        output_base_data_file=str(output),
    )
    rows = {row['id']: row for row in read_jsonl(output)}
    assert rows['1']['score'] == '99'
    assert rows['2']['note'] == 'UPDATED'
    assert rows['2']['score'] == '20'

def test_merge_fields_still_limits_what_is_merged(tmp_path: Path):
    """--merge-fields を指定した場合は、その列だけが対象になる。"""
    base = write_file(
        tmp_path / 'base.jsonl',
        '{"id": "1", "score": "10", "note": "x"}\n',
    )
    corrections = write_file(
        tmp_path / 'fix.jsonl',
        '{"id": "1", "score": "99", "note": "CHANGED"}\n',
    )
    output = tmp_path / 'merged.jsonl'
    merge(
        previous_files=[str(base)],
        modification_files=[str(corrections)],
        keys=['id'],
        merge_fields=['score'],
        output_base_data_file=str(output),
    )
    row = read_jsonl(output)[0]
    assert row['score'] == '99'
    assert row['note'] == 'x'

# --- ストリーミング読み込み ----------------------------------------------

def test_loader_does_not_hold_rows_by_default(csv_file: Path):
    """
    回帰テスト: Loader が既定で行を保持しないこと。

    以前は常に全行を溜めており、入力サイズに比例してメモリを消費していた。
    """
    loader = Loader(str(csv_file))
    assert [row['id'] for row in loader] == ['1', '2', '3']
    assert loader.rows is None

def test_loader_len_requires_keeping_rows(csv_file: Path):
    """
    件数を数えるには全件保持が要ることが、呼び出し側に示される。

    黙って全件読み込むと、メモリ消費の原因が見えなくなる。
    """
    loader = Loader(str(csv_file))
    with pytest.raises(TypeError, match='keep_rows'):
        len(loader)

def test_loader_list_materializes_rows_without_keep_rows(csv_file: Path):
    """
    回帰テスト: list(loader) で全行を取得できる。

    list() は内部で length_hint を調べ、__len__ にフォールバックする。
    以前は __len__ が RuntimeError を送出していたため、反復自体に問題が
    ないにもかかわらず全行の実体化が必ず失敗していた。TypeError なら
    length_hint は「ヒント無し」として扱い、通常の反復で実体化される。
    """
    loader = Loader(str(csv_file))
    assert [row['id'] for row in list(loader)] == ['1', '2', '3']

def test_loader_keeps_rows_when_asked(csv_file: Path):
    """keep_rows=True では件数を取得でき、二度目の走査もできる。"""
    loader = Loader(str(csv_file), keep_rows=True)
    assert len(loader) == 3
    assert [row['id'] for row in loader] == ['1', '2', '3']
    assert [row['id'] for row in loader] == ['1', '2', '3']

def test_loader_limit_stops_at_limit(csv_file: Path):
    """
    limit を指定すると先頭 N 行だけを読む。

    CSV のローダーは limit を読み捨てるため、Loader 側で打ち切らないと
    全行読み込まれてしまう。limit は Loader 側でも判定して全形式で
    同じ挙動にする。
    """
    loader = Loader(str(csv_file), limit=2)
    assert [row['id'] for row in loader] == ['1', '2']

def test_loader_limit_zero_yields_no_rows(csv_file: Path):
    """
    limit=0 は明示的なエラーになる。

    以前は 0 行だけ読んで黙って空の出力になっていたため、
    誤指定がそのまま空の納品物につながっていた。
    """
    with pytest.raises(ValueError, match='limit must be 1 or greater'):
        Loader(str(csv_file), limit=0)
    with pytest.raises(ValueError, match='limit must be 1 or greater'):
        Loader(str(csv_file), limit=-1)

def test_loader_limit_exceeding_row_count_reads_all(csv_file: Path):
    """limit が行数より大きい場合は全行を読む。"""
    loader = Loader(str(csv_file), limit=10)
    assert [row['id'] for row in loader] == ['1', '2', '3']

def test_loader_reads_shift_jis_csv(tmp_path: Path):
    """
    encoding を指定して Shift-JIS の CSV を読める。

    encoding を明示指定した場合は自動判定を行わず厳格に扱う
    (候補へのフォールバックもしない)。
    """
    source = tmp_path / 'sjis.csv'
    source.write_bytes('id,name\n1,テスト\n'.encode('cp932'))
    loader = Loader(str(source), encoding='cp932')
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_reads_shift_jis_jsonl(tmp_path: Path):
    """
    encoding を指定して Shift-JIS の JSONL を読める。

    回帰テスト: 以前は JSONL のローダーだけが encoding を指定しない
    open() を用いており、既定がロケール依存だった。ロケールが
    UTF-8 でない環境では UTF-8 の入力すら読めないうえ、
    encoding kwarg も受け付けなかった。
    """
    source = tmp_path / 'sjis.jsonl'
    source.write_bytes('{"id": 1, "name": "テスト"}\n'.encode('cp932'))
    loader = Loader(str(source), encoding='cp932')
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_jsonl_reads_utf8_by_default(tmp_path: Path):
    """JSONL の既定は UTF-8 に固定される (ロケール非依存)。"""
    source = tmp_path / 'utf8.jsonl'
    source.write_bytes('{"id": 1, "name": "テスト"}\n'.encode('utf-8'))
    loader = Loader(str(source))
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_reads_shift_jis_json(tmp_path: Path):
    """encoding を指定して Shift-JIS の単一 .json も読める。"""
    import json
    source = tmp_path / 'sjis.json'
    source.write_bytes(
        json.dumps([{'id': 1, 'name': 'テスト'}]).encode('cp932'),
    )
    loader = Loader(str(source), encoding='cp932')
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_encoding_default_stays_utf8_sig(csv_file: Path):
    """encoding を指定しない場合は既定 (utf-8-sig) のままである。"""
    loader = Loader(str(csv_file))
    assert [row['id'] for row in loader] == ['1', '2', '3']

def test_loader_auto_detects_shift_jis_csv(tmp_path: Path, capsys):
    """
    encoding を指定しなくても Shift-JIS の CSV を自動で読める。

    以前は既定の utf-8-sig で UnicodeDecodeError になり、ユーザーが
    --encoding cp932 を自分で調べて指定する必要があった。
    フォールバック時は警告を出す。
    """
    source = tmp_path / 'sjis.csv'
    source.write_bytes('id,name\n1,テスト\n'.encode('cp932'))
    loader = Loader(str(source))
    assert [row['name'] for row in loader] == ['テスト']
    captured = capsys.readouterr()
    assert 'warning' in (captured.out + captured.err)
    assert 'cp932' in (captured.out + captured.err)

def test_loader_auto_detects_shift_jis_jsonl(tmp_path: Path):
    """encoding を指定しなくても Shift-JIS の JSONL を自動で読める。"""
    source = tmp_path / 'sjis.jsonl'
    source.write_bytes('{"id": 1, "name": "テスト"}\n'.encode('cp932'))
    loader = Loader(str(source))
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_auto_detects_shift_jis_json(tmp_path: Path):
    """encoding を指定しなくても Shift-JIS の単一 .json を自動で読める。"""
    import json
    source = tmp_path / 'sjis.json'
    source.write_bytes(
        json.dumps([{'id': 1, 'name': 'テスト'}]).encode('cp932'),
    )
    loader = Loader(str(source))
    assert [row['name'] for row in loader] == ['テスト']

def test_loader_explicit_encoding_stays_strict(tmp_path: Path):
    """
    encoding を明示指定した場合はフォールバックせず UnicodeDecodeError。

    ユーザーが意図して指定したエンコーディングを別の候補で
    黙って置き換えると、気づかないうちに文字化けした納品物が
    できてしまうため、明示指定時は厳格に扱う。
    """
    source = tmp_path / 'sjis.csv'
    source.write_bytes('id,name\n1,テスト\n'.encode('cp932'))
    loader = Loader(str(source), encoding='utf-8')
    with pytest.raises(UnicodeDecodeError):
        list(loader)

def test_loader_undecodable_file_raises_value_error_with_hint(tmp_path: Path):
    """
    どの候補でもデコードできない場合は --encoding を促すエラーになる。

    以前は UnicodeDecodeError の生のメッセージだけで、
    解決方法が画面に表示されなかった。
    """
    source = tmp_path / 'binary.csv'
    # NOTE: cp932 / euc-jp / utf-8 のいずれでも不正なバイト列
    source.write_bytes(b'id,name\n\x81\x00\n')
    loader = Loader(str(source))
    with pytest.raises(ValueError, match='--encoding'):
        list(loader)

def test_streaming_writer_does_not_hold_rows(tmp_path: Path):
    """
    回帰テスト: ストリーミング書き込みで行を保持しないこと。

    書き出し済みの行を積み続けると、出力サイズに比例してメモリを消費する。
    """
    from tabpro.core.io import get_writer
    target = tmp_path / 'out.jsonl'
    writer = get_writer(str(target))
    for index in range(3):
        writer.push_row(Row.from_dict({'id': index}))
    assert writer.rows is None
    assert writer.num_rows == 3
    writer.close()
    assert len(read_jsonl(target)) == 3

def test_non_streaming_writer_still_holds_rows(tmp_path: Path):
    """全件を一度に必要とする形式では、従来どおり保持する。"""
    from tabpro.core.io import get_writer
    target = tmp_path / 'out.json'
    writer = get_writer(str(target))
    writer.push_row(Row.from_dict({'id': 1}))
    assert writer.rows is not None
    writer.close()
    assert json.loads(target.read_text(encoding='utf-8')) == [{'id': 1}]

# --- 複数値オプションの繰り返し指定 -------------------------------------

def build_parser(setup_parser) -> argparse.ArgumentParser:
    """テスト用に各コマンドのパーサーを組み立てる。"""
    parser = argparse.ArgumentParser()
    setup_parser(parser)
    return parser

def test_repeated_do_actions_accumulate():
    """
    回帰テスト: --do を複数回書いても先の指定が捨てられないこと。

    argparse の既定 (store) では後の指定が前を上書きするため、
    警告も出ないまま最初のアクションだけが無視されていた。
    """
    parser = build_parser(setup_convert_parser)
    args = parser.parse_args([
        'in.csv',
        '--do', 'cast:score=score:as=int',
        '--do', 'filter:name==bob',
    ])
    assert args.do_actions == [
        'cast:score=score:as=int',
        'filter:name==bob',
    ]

def test_single_do_with_multiple_values_still_works():
    """1つの --do に複数値を並べる従来の書き方も変わらず動く。"""
    parser = build_parser(setup_convert_parser)
    args = parser.parse_args([
        'in.csv',
        '--do', 'cast:score=score:as=int', 'filter:name==bob',
    ])
    assert args.do_actions == [
        'cast:score=score:as=int',
        'filter:name==bob',
    ]

def test_unspecified_multi_value_option_stays_none():
    """指定しなければ従来どおり None のままであること。"""
    parser = build_parser(setup_convert_parser)
    args = parser.parse_args(['in.csv'])
    assert args.do_actions is None
    assert args.pick_columns is None

def test_repeated_pick_columns_accumulate():
    """--pick も繰り返し指定が累積される。"""
    parser = build_parser(setup_convert_parser)
    args = parser.parse_args(['in.csv', '--pick', 'id', '--pick', 'name'])
    assert args.pick_columns == ['id', 'name']

@pytest.mark.parametrize(
    'setup_parser, base_args, option, dest',
    [
        (setup_sort_parser, ['in.csv'], '--sort-keys', 'sort_keys'),
        (setup_aggregate_parser, ['in.csv'], '--keys-to-expand', 'keys_to_expand'),
        (
            setup_compare_parser,
            ['a.csv', 'b.csv', '--query', 'id'],
            '--compare-keys',
            'compare_keys',
        ),
        (
            setup_merge_parser,
            ['--previous', 'a.csv', '--new', 'b.csv', '--keys', 'id'],
            '--merge-fields',
            'merge_fields',
        ),
    ],
)
def test_repeated_options_accumulate_for_every_command(
    setup_parser, base_args: list[str], option: str, dest: str,
):
    """各コマンドの複数値オプションが一様に累積されること。"""
    parser = build_parser(setup_parser)
    args = parser.parse_args(base_args + [option, 'a', option, 'b'])
    assert getattr(args, dest) == ['a', 'b']

# --- config 読み込み -----------------------------------------------------

def test_config_filter_accepts_zero_value(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: filter の value に 0 を指定しても「必須欠落」と
    見なされず、正常にフィルタが適用されること。
    '''
    config = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  filter:\n'
        '    - field: score\n'
        "      operator: '>'\n"
        '      value: 0\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id', 'score'],
    )
    rows = read_jsonl(output)
    # NOTE: score は 10 / 20 / 30 なので 0 より大きい全行が通る
    # (CSV 読み込みでは数値も文字列として読まれる)
    assert [row['id'] for row in rows] == ['1', '2', '3']

# --- アクション ------------------------------------------------------------

def test_assign_length_non_sized_value_raises():
    '''
    assign_length の対象が str / list / dict 以外の場合、
    どのフィールドで起きたか分かるエラーになること。

    NOTE: CSV では数値も文字列として読まれるため、
    直接 Row を組み立てて数値を渡す。
    '''
    from tabpro.core.actions.assign_length import assign_length
    from tabpro.core.actions.types import AssignLengthConfig

    row = Row.from_dict({'score': 10})
    config = AssignLengthConfig(target='scorelen', source='score')
    with pytest.raises(ValueError, match=r'field score has int: 10'):
        assign_length(row, config)

def test_config_yml_extension_accepted(csv_file: Path, tmp_path: Path):
    '''
    validate コマンドと同様に、設定ファイルとして .yml も受け付けること。
    '''
    config = write_file(
        tmp_path / 'config.yml',
        'process:\n'
        '  assign_length:\n'
        '    namelen: name\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id', 'namelen'],
    )
    assert read_jsonl(output)[0]['namelen'] == len('alice')

# --- 出力 Writer ---------------------------------------------------------

def test_json_writer_writes_empty_output(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: 全行フィルタされても、空配列の JSON が出力されること。
    以前は空入力で出力ファイル自体が作られなかった。
    '''
    config = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  filter:\n'
        '    - field: id\n'
        "      operator: '>'\n"
        '      value: 100\n',
    )
    output = tmp_path / 'out.json'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id'],
    )
    with open(output, 'r', encoding='utf-8') as f:
        assert json.load(f) == []

# --- アクション setup -----------------------------------------------------

def test_setup_action_boolean_options_accept_false():
    '''
    回帰テスト: CLI アクションオプションの required=false / reverse=false が
    文字列のまま truthy 扱いされて True にならないこと。

    以前は cast / parse-json / assign-id の setup だけ as_boolean を
    通していなかったため、'false' という文字列が真と判定されていた。
    '''
    from tabpro.core.actions import setup_actions_with_args
    from tabpro.core.config import Config

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=int,required=false'])
    assert config.actions[0].required is False

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=int,required=true'])
    assert config.actions[0].required is True

    config = Config()
    setup_actions_with_args(config, ['parse-json:x,a:required=false'])
    assert config.actions[0].required is False

    config = Config()
    setup_actions_with_args(config, ['assign-id:x,a:reverse=false'])
    assert config.actions[0].reverse is False

def test_setup_action_cast_default_is_cast_per_as_type():
    '''
    回帰テスト: cast の default オプションが as_type に沿って変換されること。

    以前は文字列のまま流れたため、as=int で default=0 と書くと
    文字列 '0' が書き込まれていた。
    '''
    from tabpro.core.actions import setup_actions_with_args
    from tabpro.core.config import Config

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=int,default=0'])
    assert config.actions[0].default_value == 0
    assert config.actions[0].assign_default is True

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=float,default=1.5'])
    assert config.actions[0].default_value == 1.5

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=bool,default=false'])
    assert config.actions[0].default_value is False

    # NOTE: as=str では文字列のまま扱う
    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=str,default=0'])
    assert config.actions[0].default_value == '0'

    # NOTE: 変換できない default は設定時に明示エラーになる
    with pytest.raises(ValueError, match=r'invalid default for as=int'):
        config = Config()
        setup_actions_with_args(config, ['cast:b,a:as=int,default=abc'])

def test_setup_action_cast_default_keeps_none_literal():
    '''default=None は従来どおり None として扱われること。'''
    from tabpro.core.actions import setup_actions_with_args
    from tabpro.core.config import Config

    config = Config()
    setup_actions_with_args(config, ['cast:b,a:as=int,default=None'])
    assert config.actions[0].default_value is None

def test_cast_as_bool_parses_boolean_strings():
    '''
    回帰テスト: cast as=bool の文字列変換。
    以前は bool() に通していたため、非空文字列 ('false' や '0' を含む)
    がすべて True になる無言のデータ破損が起きていた。
    '''
    from tabpro.core.actions.cast import cast
    from tabpro.core.actions.types import CastConfig

    for source_value, expected in [
        ('true', True), ('yes', True), ('on', True), ('1', True),
        ('false', False), ('no', False), ('off', False), ('0', False),
        (' True ', True), ('FALSE', False),
    ]:
        row = Row()
        row['src'] = source_value
        cast(row, CastConfig(target='dst', source='src', as_type='bool'))
        assert row.staging['dst'] is expected, source_value

    # NOTE: 非文字列は従来どおり bool() で変換する
    row = Row()
    row['src'] = 1
    cast(row, CastConfig(target='dst', source='src', as_type='bool'))
    assert row.staging['dst'] is True

def test_cast_as_bool_invalid_string_raises_and_uses_default():
    '''真偽値として解釈できない文字列は、default 無しではエラー、有りでは default。'''
    from tabpro.core.actions.cast import cast
    from tabpro.core.actions.types import CastConfig

    row = Row()
    row['src'] = 'xyz'
    with pytest.raises(ValueError, match=r'failed to cast'):
        cast(row, CastConfig(target='dst', source='src', as_type='bool'))

    row = Row()
    row['src'] = 'xyz'
    cast(row, CastConfig(
        target='dst', source='src', as_type='bool',
        assign_default=True, default_value=None,
    ))
    assert row.staging['dst'] is None

def test_setup_config_rejects_non_mapping_yaml(tmp_path: Path):
    '''
    空ファイルやリストの YAML 設定は、TypeError ではなく
    分かりやすい ValueError になること。
    '''
    from tabpro.core.config import setup_config

    empty_config = tmp_path / 'empty.yaml'
    empty_config.write_text('', encoding='utf-8')
    with pytest.raises(ValueError, match=r'must contain a mapping'):
        setup_config(config_path=str(empty_config))

    list_config = tmp_path / 'list.yaml'
    list_config.write_text('- just\n- a\n- list\n', encoding='utf-8')
    with pytest.raises(ValueError, match=r'must contain a mapping'):
        setup_config(config_path=str(list_config))

def test_assign_format_renders_template():
    '''assign-format: 行の値でテンプレートを整形し、staging に格納すること。'''
    from tabpro.core.actions.assign_format import assign_format
    from tabpro.core.actions.types import AssignFormatConfig

    row = Row()
    row['name'] = 'x'
    row['n'] = 2
    assign_format(row, AssignFormatConfig(target='id', format='{name}-{n}'))
    assert row.staging['id'] == 'x-2'

def test_assign_format_fills_undefined_fields():
    '''assign-format: 未定義フィールドは '__key__undefined__' で埋まること。'''
    from tabpro.core.actions.assign_format import assign_format
    from tabpro.core.actions.types import AssignFormatConfig

    row = Row()
    row['name'] = 'x'
    assign_format(row, AssignFormatConfig(
        target='id', format='{name}-{missing}',
    ))
    assert row.staging['id'] == 'x-__missing__undefined__'

def test_assign_length_measures_sizes():
    '''assign-length: str / list / dict のサイズを staging に格納すること。'''
    from tabpro.core.actions.assign_length import assign_length
    from tabpro.core.actions.types import AssignLengthConfig

    for source_value, expected in [('abc', 3), ([1, 2, 3, 4], 4), ({'a': 1}, 1)]:
        row = Row()
        row['src'] = source_value
        assign_length(row, AssignLengthConfig(target='len', source='src'))
        assert row.staging['len'] == expected, source_value

def test_assign_length_rejects_value_without_length():
    '''assign-length: サイズを持たない値 (数値等) は明示エラーになること。'''
    from tabpro.core.actions.assign_length import assign_length
    from tabpro.core.actions.types import AssignLengthConfig

    row = Row()
    row['src'] = 42
    with pytest.raises(ValueError, match=r'src'):
        assign_length(row, AssignLengthConfig(target='len', source='src'))

def test_assign_array_collects_values():
    '''assign-array: 各項目の値を集め、staging に格納すること。

    - 見つかった値は追加される
    - 見つからない場合は optional=True なら None を要素として追加する
    - optional=False で見つからない項目はスキップされる
    - 何も収集できなかった場合は None が格納される
    '''
    from tabpro.core.actions import assign_array
    from tabpro.core.actions.types import (
        AssignArrayConfig,
        AssignArrayElementConfig,
    )

    row = Row()
    row['a'] = 1
    row['c'] = 3
    config = AssignArrayConfig(target='arr', items=[
        AssignArrayElementConfig(source='a', optional=True),
        AssignArrayElementConfig(source='b', optional=True),
        AssignArrayElementConfig(source='c', optional=False),
    ])
    assign_array(row, config)
    assert row.staging['arr'] == [1, None, 3]

    row = Row()
    row['unrelated'] = 0
    config = AssignArrayConfig(target='arr', items=[
        AssignArrayElementConfig(source='b', optional=True),
    ])
    assign_array(row, config)
    assert row.staging['arr'] == [None]

    row = Row()
    row['unrelated'] = 0
    config = AssignArrayConfig(target='arr', items=[
        AssignArrayElementConfig(source='b', optional=False),
    ])
    assign_array(row, config)
    assert row.staging['arr'] is None

def test_assign_array_setup_from_yaml(tmp_path: Path):
    '''assign-array は YAML 設定から組み立てられること (CLI では指定不可)。'''
    from tabpro.core.config import setup_config

    config_path = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  assign_array:\n'
        '    arr:\n'
        '      - field: a\n'
        '      - field: b\n'
        '        optional: false\n'
        '      - c\n',
    )
    config = setup_config(config_path=str(config_path))
    assert len(config.actions) == 1
    items = config.actions[0].items
    # NOTE:
    #   optional の既定はソースに依存して非対称である (現行挙動)。
    #   dict 項目は optional 無指定で False、文字列項目は True。
    assert [(item.source, item.optional) for item in items] == [
        ('a', False), ('b', False), ('c', True),
    ]

def test_join_field_joins_list_values():
    '''join: リスト値を区切り文字で連結し、staging に格納すること。'''
    from tabpro.core.actions.join_field import join_field
    from tabpro.core.actions.types import JoinConfig

    row = Row()
    row['tags'] = ['a', 'b', 'c']
    join_field(row, JoinConfig(target='joined', source='tags'))
    assert row.staging['joined'] == 'a;b;c'

    row = Row()
    row['tags'] = ['a', 'b']
    join_field(row, JoinConfig(target='joined', source='tags', delimiter=','))
    assert row.staging['joined'] == 'a,b'

    # NOTE: '\n' のエスケープ表記は実行時に改行へ置き換わる
    row = Row()
    row['lines'] = ['a', 'b']
    join_field(row, JoinConfig(target='joined', source='lines', delimiter='\\n'))
    assert row.staging['joined'] == 'a\nb'

def test_join_field_stringifies_non_string_items():
    '''join: 数値など非文字列の要素を含む配列も文字列化して連結する。

    回帰テスト: 以前は str.join に直接渡していたため、parse-json で
    生成された配列に数値が混ざると TypeError で停止していた。
    '''
    from tabpro.core.actions.join_field import join_field
    from tabpro.core.actions.types import JoinConfig

    row = Row()
    row['values'] = [1, 'a', 2.5]
    join_field(row, JoinConfig(target='joined', source='values'))
    assert row.staging['joined'] == '1;a;2.5'

def test_null_is_not_written_as_none(tmp_path: Path):
    '''
    回帰テスト: null が join と assign-format で 'None' と書かれないこと。
    '''
    source = write_file(
        tmp_path / 'in.jsonl', '{"tags": ["x", null, "y"], "a": null, "b": 0}\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)], output_file=str(output),
        list_actions=['join:tags', 'assign-format:s=<{a}|{b}|{a!s}>'],
        list_pick_columns=['tags', 's'],
    )
    assert read_jsonl(output) == [{'tags': 'x;;y', 's': '<|0|None>'}]

def test_join_field_passes_through_non_list():
    '''join: 非リスト値はそのまま staging に写されること。'''
    from tabpro.core.actions.join_field import join_field
    from tabpro.core.actions.types import JoinConfig

    row = Row()
    row['src'] = 'plain'
    join_field(row, JoinConfig(target='dst', source='src'))
    assert row.staging['dst'] == 'plain'

    # NOTE: 未検出フィールドは何もしない
    row = Row()
    join_field(row, JoinConfig(target='dst', source='missing'))
    assert '__staging__.dst' not in row

def test_split_field_splits_and_cleans():
    '''split: 文字列を分割し、各要素の空白除去と空要素の除外を行うこと。'''
    from tabpro.core.actions.split_field import split_field
    from tabpro.core.actions.types import SplitConfig

    row = Row()
    row['src'] = 'a, b ,, c'
    split_field(row, SplitConfig(target='dst', source='src', delimiter=','))
    assert row.staging['dst'] == ['a', 'b', 'c']

    # NOTE: 未検出フィールドは何もしない
    row = Row()
    split_field(row, SplitConfig(target='dst', source='missing', delimiter=','))
    assert '__staging__.dst' not in row

def test_split_field_setup_converts_newline_escape():
    '''split の CLI 設定: delimiter=\n のエスケープ表記が改行に変換されること。'''
    from tabpro.core.actions import setup_actions_with_args
    from tabpro.core.config import Config

    config = Config()
    setup_actions_with_args(config, ['split:dst,src:delimiter=\\n'])
    assert config.actions[0].delimiter == '\n'

def test_split_field_passes_through_non_str():
    '''split: 非文字列値はそのまま staging に写されること。'''
    from tabpro.core.actions.split_field import split_field
    from tabpro.core.actions.types import SplitConfig

    row = Row()
    row['src'] = 5
    split_field(row, SplitConfig(target='dst', source='src', delimiter=','))
    assert row.staging['dst'] == 5

def test_replace_string_replaces_values():
    '''replace: 文字列値の置換を staging に格納すること。'''
    from tabpro.core.actions.replace_string import replace_string
    from tabpro.core.actions.types import ReplaceConfig

    row = Row()
    row['src'] = 'a-b-c'
    replace_string(row, ReplaceConfig(
        target='dst', source='src', old='-', new='_',
    ))
    assert row.staging['dst'] == 'a_b_c'

    # NOTE: count で置換回数を制限できる
    row = Row()
    row['src'] = 'a-b-c'
    replace_string(row, ReplaceConfig(
        target='dst', source='src', old='-', new='_', count=1,
    ))
    assert row.staging['dst'] == 'a_b-c'

    # NOTE: recursive=True でリスト内の文字列も置換する
    row = Row()
    row['src'] = ['a-b', 'c', 'd-e']
    replace_string(row, ReplaceConfig(
        target='dst', source='src', old='-', new='_', recursive=True,
    ))
    assert row.staging['dst'] == ['a_b', 'c', 'd_e']

    # NOTE: 非文字列 (数値等) は変更されない
    row = Row()
    row['src'] = 5
    replace_string(row, ReplaceConfig(
        target='dst', source='src', old='-', new='_',
    ))
    assert row.staging['dst'] == 5

    # NOTE: 未検出フィールドは何もしない
    row = Row()
    replace_string(row, ReplaceConfig(
        target='dst', source='missing', old='-', new='_',
    ))
    assert '__staging__.dst' not in row

def test_setup_replace_action_requires_old_and_new():
    '''replace の CLI 設定: old / new が無ければ設定時にエラーになること。'''
    from tabpro.core.actions import setup_actions_with_args
    from tabpro.core.config import Config

    with pytest.raises(ValueError, match=r'old'):
        setup_actions_with_args(Config(), ['replace:dst,src:new=_'])
    with pytest.raises(ValueError, match=r'new'):
        setup_actions_with_args(Config(), ['replace:dst,src:old=-'])

def test_excel_writer_writes_empty_output(csv_file: Path, tmp_path: Path):
    '''
    回帰テスト: 全行フィルタされても、空のブックが .xlsx で出力されること。
    以前は空入力で出力ファイル自体が作られなかった。
    '''
    config = write_file(
        tmp_path / 'config.yaml',
        'process:\n'
        '  filter:\n'
        '    - field: id\n'
        "      operator: '>'\n"
        '      value: 100\n',
    )
    output = tmp_path / 'out.xlsx'
    convert(
        input_files=[str(csv_file)],
        output_file=str(output),
        config_path=str(config),
        list_pick_columns=['id'],
    )
    assert output.exists()

# --- コンソールスクリプト -----------------------------------------------

def test_console_script_help():
    '''インストール済みであれば tabpro --help が正常終了する。'''
    executable = shutil.which('tabpro')
    if executable is None:
        pytest.skip('tabpro コマンドがインストールされていない')
    completed = subprocess.run(
        [executable, '--help'],
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0
    assert 'convert' in completed.stdout

# --- CLI パーサ層 --------------------------------------------------------

def make_parser(setup_parser):
    '''コマンドの setup_parser を空の ArgumentParser に適用する。'''
    parser = argparse.ArgumentParser()
    setup_parser(parser)
    return parser

def test_sort_parser_wiring():
    '''sort コマンドの別名オプションと action=extend の累積を検証する。'''
    from tabpro.commands.sort_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        'in1.csv', 'in2.csv',
        '-K', 'a', 'b', '--sort-key', 'c',
        '--output', 'out.jsonl',
        '--reverse', '--numeric',
    ])
    assert args.input_files == ['in1.csv', 'in2.csv']
    # NOTE:
    #   action='extend' により繰り返し指定が累積される。
    #   1つの指定内の複数値は nargs='+' で受け取る
    #   (カンマ ('b,c') は分割されず1つのキー名として扱われる)。
    assert args.sort_keys == ['a', 'b', 'c']
    assert args.output_file == 'out.jsonl'
    assert args.reverse is True
    assert args.numeric is True
    # NOTE: 必須オプションの欠落はパース時にエラーになる
    with pytest.raises(SystemExit):
        make_parser(setup_parser).parse_args(['in1.csv'])

def test_limit_option_wiring():
    '''--limit が入力読み込み系のコマンドに公開されていることを検証する。'''
    args = make_parser(setup_sort_parser).parse_args(
        ['in.csv', '-K', 'id', '--limit', '5'],
    )
    assert args.limit == 5
    args = make_parser(setup_sort_parser).parse_args(['in.csv', '-K', 'id'])
    assert args.limit is None
    args = make_parser(setup_convert_parser).parse_args(
        ['in.csv', '--limit', '5'],
    )
    assert args.limit == 5
    args = make_parser(setup_sort_parser).parse_args(
        ['in.csv', '-K', 'id', '--encoding', 'cp932'],
    )
    assert args.encoding == 'cp932'

def test_convert_parser_wiring():
    '''convert コマンドのオプションの別名と累積を検証する。'''
    from tabpro.commands.convert_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        'in.csv',
        '-O', 'out.jsonl',
        '-f', 'filtered.jsonl',
        '-c', 'config.yaml',
        '--pick', 'id', '--pick-columns', 'name=x',
        '--do', 'cast:b,a:as=int', '--do-actions', 'filter:a>0',
        '--action-delimiter', '=',
        '--output-debug', '--no-header', '--all-sheets',
    ])
    assert args.output_file == 'out.jsonl'
    assert args.output_file_filtered_out == 'filtered.jsonl'
    assert args.config == 'config.yaml'
    assert args.pick_columns == ['id', 'name=x']
    assert args.do_actions == ['cast:b,a:as=int', 'filter:a>0']
    assert args.action_delimiter == '='
    assert args.output_debug is True
    assert args.no_header is True
    assert args.all_sheets is True

def test_aggregate_parser_wiring():
    '''aggregate コマンドのオプションの別名と累積を検証する。'''
    from tabpro.commands.aggregate_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        'in.csv',
        '-O', 'out.jsonl',
        '--keys-to-show-duplicates', 'a', 'b', '--keys-to-show-duplicates', 'c',
        '--keys-to-show-all-count', 'd',
        '--expand', 'e', 'f',
        '--count-threshold', '10',
        '--count-max-length', '20',
        '--compare',
        '--sheet', 'Sheet1',
    ])
    assert args.keys_to_show_duplicates == ['a', 'b', 'c']
    assert args.keys_to_show_all_count == ['d']
    assert args.keys_to_expand == ['e', 'f']
    assert args.show_count_threshold == 10
    assert args.show_count_max_length == 20
    assert args.compare_columns is True
    assert args.sheet == 'Sheet1'
    assert args.all_sheets is False

def test_merge_parser_wiring():
    '''merge コマンドの必須オプションと別名を検証する。'''
    from tabpro.commands.merge_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        '--previous', 'old.csv', '--old', 'old2.csv',
        '--modify', 'new.csv',
        '-K', 'id', '--keys', 'subkey',
        '--output-base', 'base.jsonl',
        '--merge-field', 'a', '--merge-fields', 'b',
        '--merge-staging', '--staging',
    ])
    assert args.previous_files == ['old.csv', 'old2.csv']
    assert args.modification_files == ['new.csv']
    assert args.keys == ['id', 'subkey']
    assert args.output_base_data_file == 'base.jsonl'
    assert args.merge_fields == ['a', 'b']
    assert args.merge_staging is True
    assert args.use_staging is True
    # NOTE: 必須オプションは3つある (previous / modification / keys)
    with pytest.raises(SystemExit):
        make_parser(setup_parser).parse_args(['--previous', 'old.csv'])

def test_validate_parser_wiring():
    '''validate コマンドの必須オプションと別名を検証する。'''
    from tabpro.commands.validate_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        'in.csv', 'in2.csv',
        '--schema', 'schema.yaml',
        '--valid', 'ok.jsonl',
        '--invalid', 'ng.jsonl',
        '--report', 'report.txt',
        '--all-sheets',
    ])
    assert args.input_files == ['in.csv', 'in2.csv']
    assert args.schema == 'schema.yaml'
    assert args.output_valid == 'ok.jsonl'
    assert args.output_invalid == 'ng.jsonl'
    assert args.report == 'report.txt'
    assert args.all_sheets is True
    with pytest.raises(SystemExit):
        make_parser(setup_parser).parse_args(['in.csv'])

def test_compare_parser_wiring():
    '''compare コマンドの必須オプションと別名を検証する。'''
    from tabpro.commands.compare_tables import setup_parser
    args = make_parser(setup_parser).parse_args([
        'old.csv', 'new.csv',
        '-O', 'diff.jsonl',
        '-Q', 'id', '--query', 'subkey',
        '-C', 'a', '--compare', 'b',
    ])
    assert args.query_keys == ['id', 'subkey']
    assert args.compare_keys == ['a', 'b']
    assert args.output_path == 'diff.jsonl'
    with pytest.raises(SystemExit):
        make_parser(setup_parser).parse_args(['old.csv', 'new.csv'])

def test_main_without_command_prints_help_and_exits(monkeypatch, capsys):
    '''コマンドを指定せずに起動すると help を表示して終了コード1で終わる。'''
    import sys
    from tabpro import cli
    monkeypatch.setattr(sys, 'argv', ['tabpro'])
    with pytest.raises(SystemExit) as exc_info:
        cli.main()
    assert exc_info.value.code == 1
    captured = capsys.readouterr()
    assert 'convert' in captured.out

def test_main_version_flag_prints_version_and_exits(monkeypatch, capsys):
    '''--version は他の引数を処理せず、バージョン表示のみで終了する。'''
    import sys
    from tabpro import cli
    monkeypatch.setattr(sys, 'argv', ['tabpro', '--version'])
    with pytest.raises(SystemExit) as exc_info:
        cli.main()
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert captured.out.startswith('tabpro v')

def test_logs_do_not_mix_into_the_report(csv_file: Path):
    '''
    回帰テスト: aggregate -v のレポートを標準出力で受けても、ログが混ざらないこと。
    '''
    completed = run_tabpro('aggregate', '-v', csv_file.name, cwd=csv_file.parent)
    assert json.loads(completed.stdout)['num_rows'] == 3
    assert 'DEBUG' in completed.stderr

def make_error_args_parser(handler):
    '''parse_and_run の検証用に、失敗する handler を持つパーサを組み立てる。'''
    parser = argparse.ArgumentParser()
    parser.add_argument('inputs', nargs='*')
    parser.add_argument('--verbose', action='store_true')
    parser.set_defaults(handler=handler)
    return parser

def test_cli_common_error_prints_clean_message_and_exits_2(monkeypatch, capsys):
    '''
    実行時エラーは1行のメッセージと終了コード2で伝わる。

    validate コマンドが持つ終了コード契約 (実行不能=2) を、
    他のコマンドにも適用する。生トレースバックと終了コード1のままでは、
    シェルや CI から扱いにくい。
    '''
    import sys
    from tabpro import cli

    def failing_handler(args):
        raise FileNotFoundError('File not found: missing.csv')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv'])
    monkeypatch.delenv('DEBUG', raising=False)
    with pytest.raises(SystemExit) as exc_info:
        cli.parse_and_run(parser)
    assert exc_info.value.code == 2
    captured = capsys.readouterr()
    assert 'error: File not found: missing.csv' in captured.err

def test_cli_error_keeps_traceback_when_verbose(monkeypatch):
    '''--verbose では調査のためにトレースバックをそのまま表示する。'''
    import sys
    from tabpro import cli

    def failing_handler(args):
        raise ValueError('boom')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv', '--verbose'])
    monkeypatch.delenv('DEBUG', raising=False)
    with pytest.raises(ValueError, match='boom'):
        cli.parse_and_run(parser)

def test_cli_error_keeps_traceback_when_debug_env(monkeypatch):
    '''DEBUG 環境変数でもトレースバックをそのまま表示する。'''
    import sys
    from tabpro import cli

    def failing_handler(args):
        raise ValueError('boom')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv'])
    monkeypatch.setenv('DEBUG', '1')
    with pytest.raises(ValueError, match='boom'):
        cli.parse_and_run(parser)

def test_cli_unknown_encoding_exits_2(monkeypatch, capsys):
    '''
    誤った --encoding 指定 (LookupError) も共通ハンドラで伝わる。

    LookupError は KeyError の親クラスなので、存在しない列を参照した
    KeyError もこの経路で扱われる。
    '''
    import sys
    from tabpro import cli

    def failing_handler(args):
        raise LookupError('unknown encoding: no-such-codec')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv'])
    monkeypatch.delenv('DEBUG', raising=False)
    with pytest.raises(SystemExit) as exc_info:
        cli.parse_and_run(parser)
    assert exc_info.value.code == 2
    captured = capsys.readouterr()
    assert 'error: unknown encoding: no-such-codec' in captured.err

def test_cli_yaml_syntax_error_exits_2(monkeypatch, capsys):
    '''
    設定ファイルの YAML 構文エラーも共通ハンドラで伝わる。

    以前は yaml.YAMLError が共通ハンドラの対象外で、
    生トレースバックがそのまま表示されていた。
    '''
    import sys

    import yaml as yaml_module

    from tabpro import cli

    def failing_handler(args):
        raise yaml_module.YAMLError('while parsing a flow node')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv'])
    monkeypatch.delenv('DEBUG', raising=False)
    with pytest.raises(SystemExit) as exc_info:
        cli.parse_and_run(parser)
    assert exc_info.value.code == 2
    captured = capsys.readouterr()
    assert 'error: while parsing a flow node' in captured.err

def test_cli_unicode_decode_error_shows_encoding_hint(monkeypatch, capsys):
    """
    デコードエラーには --encoding のヒントが付く。

    どの候補でも読めない、または明示指定したエンコーディングが
    違う場合に、解決方法が画面に表示されるようにする。
    """
    import sys

    from tabpro import cli

    def failing_handler(args):
        raise UnicodeDecodeError('utf-8', b'\x83', 0, 1, 'invalid start byte')

    parser = make_error_args_parser(failing_handler)
    monkeypatch.setattr(sys, 'argv', ['tabpro', 'in.csv'])
    monkeypatch.delenv('DEBUG', raising=False)
    with pytest.raises(SystemExit) as exc_info:
        cli.parse_and_run(parser)
    assert exc_info.value.code == 2
    captured = capsys.readouterr()
    assert '--encoding' in captured.err

# --- 失敗したときに既存の出力を失わないこと -----------------------------

def leftover_files(directory: Path) -> list[str]:
    """一時ファイルが残っていないかを調べる。"""
    return [path.name for path in directory.iterdir() if path.name.endswith('.tmp')]

@pytest.mark.parametrize('name', ['out.csv', 'out.json', 'out.jsonl', 'out.xlsx'])
def test_convert_failure_keeps_the_existing_output(tmp_path: Path, name: str):
    """
    回帰テスト: 失敗した変換が、既存の出力ファイルを壊さないこと。

    以前は入力のパスを間違えただけで既存の出力が空になり、途中の行で
    失敗すると、そこまでの行だけの出力が完成品のように残っていた。
    """
    output = tmp_path / name
    output.write_bytes(b'precious')
    with pytest.raises(FileNotFoundError):
        convert(input_files=[str(tmp_path / 'missing.csv')], output_file=str(output))
    assert output.read_bytes() == b'precious'

    source = tmp_path / 'in.csv'
    source.write_text('a\n1\nx\n', encoding='utf-8')
    with pytest.raises(ValueError):
        convert(
            input_files=[str(source)],
            output_file=str(output),
            list_actions=['cast:a=a:as=int'],
        )
    assert output.read_bytes() == b'precious'
    assert leftover_files(tmp_path) == []

def test_convert_failure_leaves_no_partial_output(tmp_path: Path):
    """回帰テスト: 途中で失敗したとき、途中までの出力を作らないこと。"""
    source = tmp_path / 'in.csv'
    source.write_text('a\n1\nx\n', encoding='utf-8')
    for name in ['out.json', 'out.jsonl']:
        with pytest.raises(ValueError):
            convert(
                input_files=[str(source)],
                output_file=str(tmp_path / name),
                list_actions=['cast:a=a:as=int'],
            )
    assert [path.name for path in tmp_path.iterdir()] == ['in.csv']

def test_sort_in_place_failure_keeps_the_input(tmp_path: Path):
    """
    回帰テスト: 入力と同じパスへの sort が失敗しても、入力を失わないこと。

    対になっていないサロゲートは UTF-8 にできず、書き込みの途中で失敗する。
    """
    source = tmp_path / 'in.jsonl'
    source.write_text('{"a": 2, "b": "\\ud800"}\n{"a": 1}\n', encoding='utf-8')
    before = source.read_bytes()
    with pytest.raises(ValueError):
        sort(input_files=[str(source)], sort_keys=['a'], output_file=str(source))
    assert source.read_bytes() == before
    assert leftover_files(tmp_path) == []

def test_validate_failure_keeps_the_existing_outputs(tmp_path: Path):
    """回帰テスト: 検査が途中で止まったとき、既存の出力を残すこと。"""
    source = tmp_path / 'in.csv'
    source.write_text('id\n1\n2,3\n', encoding='utf-8')
    schema = tmp_path / 'schema.yaml'
    schema.write_text('columns:\n  id:\n    required: true\n', encoding='utf-8')
    valid = tmp_path / 'valid.jsonl'
    valid.write_text('precious', encoding='utf-8')
    with pytest.raises(ValueError):
        validate(
            input_files=[str(source)],
            schema_path=str(schema),
            output_valid=str(valid),
        )
    assert valid.read_text(encoding='utf-8') == 'precious'

@pytest.mark.skipif(os.name == 'nt', reason='POSIX のグループを前提とする')
def test_output_keeps_the_group(tmp_path: Path, csv_file: Path):
    """回帰テスト: 出力を置き換えても、ファイルのグループが変わらないこと。"""
    output = tmp_path / 'out.csv'
    output.write_text('old', encoding='utf-8')
    others = [gid for gid in os.getgroups() if gid != output.stat().st_gid]
    if not others:
        pytest.skip('ほかに属しているグループが無い')
    os.chown(output, -1, others[0])
    convert(input_files=[str(csv_file)], output_file=str(output))
    assert output.stat().st_gid == others[0]
    assert output.read_text(encoding='utf-8') != 'old'

@pytest.mark.skipif(not hasattr(os, 'setxattr'), reason='Linux の拡張属性を前提とする')
def test_output_keeps_extended_attributes(tmp_path: Path, csv_file: Path):
    """回帰テスト: 出力を置き換えても、拡張属性 (ACL も含む) と更新日時が正しいこと。"""
    output = tmp_path / 'out.csv'
    output.write_text('old', encoding='utf-8')
    os.utime(output, (0, 0))
    try:
        os.setxattr(output, 'user.tabpro', b'1')
    except OSError:
        pytest.skip('拡張属性を使えないファイルシステム')
    convert(input_files=[str(csv_file)], output_file=str(output))
    assert os.getxattr(output, 'user.tabpro') == b'1'
    assert output.stat().st_mtime > 0

@pytest.mark.skipif(os.name == 'nt', reason='POSIX の権限とリンクを前提とする')
def test_output_keeps_permissions_and_links(tmp_path: Path, csv_file: Path):
    """出力の置き換えが、権限・シンボリックリンク・ハードリンクを保つこと。"""
    real = tmp_path / 'real.jsonl'
    real.write_text('old', encoding='utf-8')
    real.chmod(0o640)
    link = tmp_path / 'link.jsonl'
    link.symlink_to(real)
    convert(input_files=[str(csv_file)], output_file=str(link))
    assert link.is_symlink()
    assert len(read_jsonl(real)) == 3
    assert real.stat().st_mode & 0o777 == 0o640

    hard = tmp_path / 'hard.jsonl'
    os.link(real, hard)
    convert(input_files=[str(csv_file)], output_file=str(hard), limit=1)
    assert len(read_jsonl(real)) == 1

    if os.geteuid() != 0:
        real.chmod(0o440)
        with pytest.raises(PermissionError):
            convert(input_files=[str(csv_file)], output_file=str(real))
        assert len(read_jsonl(real)) == 1

def test_output_that_cannot_be_replaced_is_overwritten(
    tmp_path: Path, csv_file: Path, monkeypatch,
):
    """
    回帰テスト: 置き換えられない出力先には、直接書き込むこと。

    コンテナにファイル単位でマウントされた出力先は、置き換えると EBUSY になる。
    """
    output = tmp_path / 'out.jsonl'
    output.write_text('old', encoding='utf-8')
    inode = output.stat().st_ino
    def refuse(source, target):
        raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), str(source), None, str(target))
    monkeypatch.setattr(os, 'replace', refuse)
    convert(input_files=[str(csv_file)], output_file=str(output))
    assert len(read_jsonl(output)) == 3
    assert output.stat().st_ino == inode
    assert leftover_files(tmp_path) == []

def test_convert_streams_filtered_out_rows(tmp_path: Path, monkeypatch):
    """回帰テスト: 除外行を溜め込まず、読みながら書き出すこと。"""
    from tabpro.core import convert as convert_module
    source = tmp_path / 'in.csv'
    source.write_text('a\n1\n2\n', encoding='utf-8')
    writers = []
    original = convert_module.get_writer
    def recording_get_writer(*args, **kwargs):
        writers.append(original(*args, **kwargs))
        return writers[-1]
    monkeypatch.setattr(convert_module, 'get_writer', recording_get_writer)
    convert(
        input_files=[str(source)],
        output_file=str(tmp_path / 'out.jsonl'),
        output_file_filtered_out=str(tmp_path / 'rejected.jsonl'),
        list_actions=['filter:a==1'],
    )
    assert [(writer.num_rows, writer.rows) for writer in writers] == [(1, None), (1, None)]
    assert read_jsonl(tmp_path / 'rejected.jsonl') == [{'a': '2'}]

def test_second_output_failure_keeps_the_first_output(csv_file: Path, tmp_path: Path):
    """2つ目の出力先を開けないとき、1つ目の既存の出力を壊さないこと。"""
    schema = tmp_path / 'schema.yaml'
    schema.write_text('columns:\n  id:\n    required: true\n', encoding='utf-8')
    output = tmp_path / 'out.jsonl'
    output.write_text('precious', encoding='utf-8')
    unwritable = str(tmp_path / 'no-such-directory' / 'other.jsonl')
    with pytest.raises(FileNotFoundError, match='other.jsonl'):
        convert(
            input_files=[str(csv_file)],
            output_file=str(output),
            output_file_filtered_out=unwritable,
        )
    with pytest.raises(FileNotFoundError, match='other.jsonl'):
        validate(
            input_files=[str(csv_file)],
            schema_path=str(schema),
            output_valid=str(output),
            output_invalid=unwritable,
        )
    assert output.read_text(encoding='utf-8') == 'precious'

# --- Excel を経由しても値が変わらないこと -------------------------------

def test_excel_round_trip_keeps_text(tmp_path: Path):
    """
    回帰テスト: 文字列が Excel を経由しても、そのまま戻ること。

    以前は 'NA' や 'None' が欠損として読まれ、'=' で始まる文字列は
    数式として書かれて、どちらも値が消えていた。
    """
    values = ['NA', 'None', 'null', 'nan', '#N/A', '=1+2', '=)', '007', '1.10', 'a\nb']
    source = tmp_path / 'in.jsonl'
    source.write_text(
        ''.join(json.dumps({'=k': v, 'v': v}) + '\n' for v in values),
        encoding='utf-8',
    )
    book = tmp_path / 'book.xlsx'
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(book))
    convert(input_files=[str(book)], output_file=str(output))
    assert read_jsonl(output) == [{'=k': v, 'v': v} for v in values]

def test_excel_reads_empty_and_error_cells_as_missing(tmp_path: Path):
    """空のセルとエラー値のセルは、従来どおり欠損として読むこと。"""
    import openpyxl
    book = openpyxl.Workbook()
    book.active.append(['id', 'v'])
    book.active.append(['1', None])
    book.active.append(['2', '#N/A'])
    book.save(tmp_path / 'book.xlsx')
    rows = [dict(row.items()) for row in Loader(str(tmp_path / 'book.xlsx'), quiet=True)]
    assert rows == [{'id': '1', 'v': None}, {'id': '2', 'v': None}]

def test_excel_writer_keeps_long_integers(tmp_path: Path):
    """回帰テスト: 欠損のある列の長い整数が、丸められないこと。"""
    source = tmp_path / 'in.jsonl'
    source.write_text(
        '{"id": 12345678901234567}\n{"id": null}\n{"x": 1}\n', encoding='utf-8',
    )
    book = tmp_path / 'book.xlsx'
    convert(input_files=[str(source)], output_file=str(book))
    rows = [dict(row.items()) for row in Loader(str(book), quiet=True)]
    assert rows[0]['id'] == '12345678901234567'
    assert [row['x'] for row in rows] == [None, None, '1']

def test_excel_date_header_can_be_converted(tmp_path: Path):
    """回帰テスト: 見出しが日付のブックを JSONL に変換できること。"""
    import datetime
    import openpyxl
    book = openpyxl.Workbook()
    book.active.append(['id', datetime.datetime(2026, 1, 1), 2025])
    book.active.append(['1', 'a', 'b'])
    book.save(tmp_path / 'book.xlsx')
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(tmp_path / 'book.xlsx')], output_file=str(output))
    assert read_jsonl(output) == [{'id': '1', '2026-01-01 00:00:00': 'a', '2025': 'b'}]

def test_excel_writer_reports_values_it_cannot_hold(tmp_path: Path, capsys):
    """セルに入らない値を、黙って切り詰めたりトレースバックで落ちたりしないこと。"""
    source = tmp_path / 'in.jsonl'
    source.write_text(json.dumps({'long': 'x' * 40000}) + '\n', encoding='utf-8')
    convert(input_files=[str(source)], output_file=str(tmp_path / 'out.xlsx'))
    captured = capsys.readouterr()
    assert 'truncated' in captured.out + captured.err
    source.write_text(json.dumps({'a': 'x\x0by'}) + '\n', encoding='utf-8')
    with pytest.raises(ValueError, match='control characters'):
        convert(input_files=[str(source)], output_file=str(tmp_path / 'out.xlsx'))

# --- 文字コードの自動判定 -------------------------------------------------

@pytest.mark.parametrize('encoding, text', [
    # 回帰テスト: 半角カナの並びとして cp932 でも読める EUC-JP
    ('euc-jp', 'あいう'),
    ('euc-jp', 'テスト'),
    ('cp932', 'ひらがなと漢字'),
    ('cp932', 'ｶﾌﾞｼｷｶｲｼﾔ'),
])
def test_loader_detects_japanese_encodings(tmp_path: Path, encoding: str, text: str):
    """README のとおり、Shift-JIS と EUC-JP を区別して読めること。"""
    source = tmp_path / 'in.csv'
    source.write_bytes(f'id,name\n1,{text}\n'.encode(encoding))
    rows = [dict(row.items()) for row in Loader(str(source), quiet=True)]
    assert rows == [{'id': '1', 'name': text}]

@pytest.mark.parametrize('encoding', ['utf-16', 'utf-16-be'])
def test_loader_detects_utf16_with_bom(tmp_path: Path, encoding: str):
    """回帰テスト: BOM 付きの UTF-16 を cp932 として読まず、自動で判定すること。"""
    source = tmp_path / 'in.tsv'
    text = 'id\tname\r\n1\tあ\r\n'
    if encoding == 'utf-16-be':
        text = '\ufeff' + text
    source.write_bytes(text.encode(encoding))
    for options in [{}, {'encoding': 'utf-16'}]:
        rows = [dict(row.items()) for row in Loader(str(source), quiet=True, **options)]
        assert rows == [{'id': '1', 'name': 'あ'}]
    for name, text in [('in.jsonl', '{"a": "あ"}\r\n'), ('in.json', '[{"a": "あ"}]')]:
        source = tmp_path / name
        source.write_bytes(('\ufeff' + text).encode('utf-16-le'))
        for quiet in [True, False]:
            assert [row['a'] for row in Loader(str(source), quiet=quiet)] == ['あ']

@pytest.mark.parametrize('content, message', [
    ('\ufeffid\n1\n'.encode('utf-16-le') + b'x', 'starts like UTF-16'),
    ('\ufeffid\n1\n'.encode('utf-32-le'), '--encoding utf-32'),
])
def test_loader_does_not_misread_other_files_as_utf16(
    tmp_path: Path, content: bytes, message: str,
):
    """途中で切れた UTF-16 と UTF-32 は、読まずに理由を示すこと。"""
    source = tmp_path / 'in.csv'
    source.write_bytes(content)
    with pytest.raises(ValueError, match=message):
        list(Loader(str(source), quiet=True))

# --- ドットを含む列名 -----------------------------------------------------

def test_dots_without_a_name_on_both_sides_do_not_nest(tmp_path: Path):
    """回帰テスト: 列名 'No.' が JSON で {"No": {"": ...}} にならないこと。"""
    header = ['No.', '.NET', 'etc...', 'user.name', 'user.no.', 'No']
    source = write_file(
        tmp_path / 'in.csv', ','.join(header) + '\n1,2,3,4,5,6\n',
    )
    output = tmp_path / 'out.jsonl'
    convert(input_files=[str(source)], output_file=str(output))
    assert read_jsonl(output) == [{
        'No.': '1', '.NET': '2', 'etc...': '3',
        'user': {'name': '4', 'no.': '5'}, 'No': '6',
    }]
    back = tmp_path / 'back.csv'
    convert(input_files=[str(output)], output_file=str(back))
    assert back.read_text(encoding='utf-8') == source.read_text(encoding='utf-8')

def test_columns_with_a_trailing_dot_work_in_every_step(tmp_path: Path):
    """アクション・--pick・merge・compare で、'No.' や '.NET' を使えること。"""
    source = write_file(tmp_path / 'in.csv', 'No.,No,.NET\n1,a,x\n2,b,y\n')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)], output_file=str(output),
        list_actions=['cast:No.:as=int', 'filter:No.>1', 'assign:.NET', 'assign-format:s={No.}{.NET}'],
        list_pick_columns=['No.', '.NET', 's'],
    )
    assert read_jsonl(output) == [{'No.': 2, '.NET': 'y', 's': '2y'}]
    # NOTE: 'No' を外しても、別の列の 'No.' は残る
    omitted = tmp_path / 'omitted.csv'
    convert(input_files=[str(source)], output_file=str(omitted), list_actions=['omit:No'])
    assert omitted.read_text(encoding='utf-8') == 'No.,.NET\n1,x\n2,y\n'
    new = write_file(tmp_path / 'new.csv', 'No.,No\n2,c\n')
    merged = tmp_path / 'merged.jsonl'
    merge([str(source)], [str(new)], keys=['No.'], output_base_data_file=str(merged))
    assert [row['No'] for row in read_jsonl(merged)] == ['a', 'c']
    diff = tmp_path / 'diff.jsonl'
    changed = write_file(tmp_path / 'changed.csv', 'No,No.\na,1\nb,3\n')
    compare(str(source), str(changed), str(diff), query_keys=['No'], compare_keys=['No.'])
    assert read_jsonl(diff) == [{'key': 'b', 'diff': {'-No.': '2', '+No.': '3'}}]

# --- 入力の境界 -----------------------------------------------------------

def test_csv_reads_very_long_fields(tmp_path: Path):
    """回帰テスト: 131072 文字を超える値を持つ CSV を読めること。"""
    source = tmp_path / 'in.csv'
    source.write_text('id,text\n1,' + 'x' * 200000 + '\n', encoding='utf-8')
    rows = list(Loader(str(source), quiet=True))
    assert len(rows[0]['text']) == 200000

@pytest.mark.parametrize('no_header', [False, True])
def test_csv_skips_blank_lines_and_warns(tmp_path: Path, capsys, no_header: bool):
    """回帰テスト: CSV の空行をエラーにせず、読み飛ばして行番号を警告すること。"""
    source = tmp_path / 'in.csv'
    source.write_text('\nid,note\n1,"a\n\nb"\n\n2,\n\n', encoding='utf-8')
    rows = [list(row.flat.values()) for row in Loader(str(source), no_header=no_header)]
    assert rows == ([['id', 'note']] if no_header else []) + [['1', 'a\n\nb'], ['2', '']]
    captured = capsys.readouterr()
    merged = ' '.join((captured.out + captured.err).split())
    assert 'warning: 3 blank line(s) were skipped' in merged
    assert '(line 1, 6, 8)' in merged

def test_csv_still_rejects_rows_with_missing_fields(tmp_path: Path):
    """空行ではない、列数の合わない行は、これまでどおりエラーにすること。"""
    source = tmp_path / 'in.csv'
    source.write_text('id,note\n1,a\n \n', encoding='utf-8')
    with pytest.raises(ValueError, match='has 1 fields'):
        list(Loader(str(source), quiet=True))

def test_jsonl_limit_does_not_count_blank_lines(tmp_path: Path):
    """回帰テスト: --limit が、読み飛ばす空行を行数に含めないこと。"""
    source = tmp_path / 'in.jsonl'
    source.write_text('\n\n{"a": 1}\n\n{"a": 2}\n{"a": 3}\n', encoding='utf-8')
    rows = list(Loader(str(source), quiet=True, limit=2))
    assert [row['a'] for row in rows] == [1, 2]

@pytest.mark.parametrize('name, content, message', [
    ('in.jsonl', '{"a": 1}\n[1]\n', 'line 2 of'),
    ('in.jsonl', '{"a": 1}\n{"a" 1}\n', 'in.jsonl: line 2 column 6'),
    ('in.json', '[{"a": 1}, 2]', 'item 2 of'),
])
def test_json_errors_say_where_the_problem_is(
    tmp_path: Path, name: str, content: str, message: str,
):
    """回帰テスト: 行として読めない JSON を、場所を示すエラーにすること。"""
    source = tmp_path / name
    source.write_text(content, encoding='utf-8')
    with pytest.raises(ValueError, match=message):
        list(Loader(str(source), quiet=True))

def test_uppercase_extensions_are_accepted(tmp_path: Path):
    """回帰テスト: 大文字の拡張子でも読み書きできること。"""
    source = tmp_path / 'IN.CSV'
    source.write_text('a\n1\n', encoding='utf-8')
    for name in ['B.XLSX', 'C.TSV', 'D.JSON', 'E.JSONL']:
        output = tmp_path / name
        convert(input_files=[str(source)], output_file=str(output))
        source = output
    assert read_jsonl(source) == [{'a': '1'}]

# --- 終了コード -----------------------------------------------------------

def run_tabpro(*args: str, cwd: Path) -> subprocess.CompletedProcess:
    """tabpro を別のプロセスとして実行する。"""
    return subprocess.run(
        [sys.executable, '-m', 'tabpro.cli', *args],
        cwd=cwd, capture_output=True, text=True, encoding='utf-8',
    )

def test_validate_exits_2_when_the_check_cannot_run(tmp_path: Path):
    """
    回帰テスト: 検査できなかったときに、違反があったことを表す 1 で終わらないこと。
    """
    (tmp_path / 'in.csv').write_text('id\n1\n', encoding='utf-8')
    (tmp_path / 'broken.xlsx').write_text('not a zip file', encoding='utf-8')
    (tmp_path / 'folder.csv').mkdir()
    (tmp_path / 'ok.yaml').write_text(
        'columns:\n  id:\n    required: true\n', encoding='utf-8',
    )
    (tmp_path / 'bad.yaml').write_text(
        'columns:\n  id:\n    pattern: "["\n', encoding='utf-8',
    )
    for source, schema, message in [
        ('broken.xlsx', 'ok.yaml', 'broken.xlsx is not a valid .xlsx file'),
        ('folder.csv', 'ok.yaml', 'folder.csv'),
        ('in.csv', 'bad.yaml', "pattern of column 'id'"),
    ]:
        result = run_tabpro('validate', source, '--schema', schema, cwd=tmp_path)
        assert result.returncode == 2, result.stderr
        assert message in result.stderr
        assert 'Traceback' not in result.stderr

def test_invalid_filter_pattern_exits_2(tmp_path: Path):
    """回帰テスト: 正規表現の誤りが、トレースバックにならないこと。"""
    (tmp_path / 'in.csv').write_text('id\n1\n', encoding='utf-8')
    result = run_tabpro(
        'convert', 'in.csv', '--do', 'filter:id=~[', '--output', 'out.csv', cwd=tmp_path,
    )
    assert result.returncode == 2
    assert 'Traceback' not in result.stderr

@pytest.mark.skipif(os.name == 'nt', reason='POSIX のパイプを前提とする')
def test_aggregate_survives_a_closed_pipe(tmp_path: Path):
    """回帰テスト: head などが先に終わっても、トレースバックを出さないこと。"""
    (tmp_path / 'in.csv').write_text(
        ','.join(f'c{i}' for i in range(3000)) + '\n'
        + ','.join(str(i) for i in range(3000)) + '\n',
        encoding='utf-8',
    )
    with subprocess.Popen(
        [sys.executable, '-m', 'tabpro.cli', 'aggregate', 'in.csv'],
        cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as process:
        process.stdout.read(1)
        process.stdout.close()
        stderr = process.stderr.read().decode('utf-8')
    assert 'BrokenPipeError' not in stderr

def test_sqlalchemy_errors_are_reported_as_value_errors(tmp_path: Path):
    """回帰テスト: SQLAlchemy の例外が、トレースバックのまま漏れないこと。"""
    pytest.importorskip('sqlalchemy')
    for url in [
        'sqlite+pysqlite:///:memory:', 'not a url', 'sqlite+nosuchdriver:///x.db',
    ]:
        with pytest.raises(ValueError):
            list(iter_sqlalchemy_rows(url, 'SELECT x FROM missing_table'))

# --- .dbq の接続先 ---------------------------------------------------------

@pytest.mark.parametrize('name', ['a#b.db', 'a?b.db', 'a%20b.db'])
def test_dbq_opens_paths_with_special_characters(tmp_path: Path, monkeypatch, name: str):
    """回帰テスト: 記号を含むパスのデータベースを読み、余計なファイルを作らないこと。"""
    import sqlite3
    if os.name == 'nt' and '?' in name:
        pytest.skip('Windows ではファイル名に使えない')
    monkeypatch.chdir(tmp_path)
    connection = sqlite3.connect(name)
    connection.execute('CREATE TABLE t (id INTEGER)')
    connection.execute('INSERT INTO t VALUES (1)')
    connection.commit()
    connection.close()
    Path('q.dbq').write_text(
        f'url: "sqlite:///{name}"\nquery: SELECT id FROM t\n', encoding='utf-8',
    )
    rows = [dict(row.items()) for row in Loader('q.dbq', quiet=True)]
    assert rows == [{'id': 1}]
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted([name, 'q.dbq'])

@pytest.mark.parametrize('url', [
    'postgresql://user:se/cret@host/db',
    'postgresql://user:se@cret@host/db',
    'mysql://host/db?user=u&password=secret',
])
def test_mask_url_hides_unescaped_passwords(url: str):
    """回帰テスト: 記号を含むパスワードがログに残らないこと。"""
    masked = mask_url(url)
    assert 'cret' not in masked
    assert 'host/db' in masked

# --- アクションの境界 -----------------------------------------------------

def test_omit_nested_field_under_null(tmp_path: Path):
    """回帰テスト: 親が null や文字列の行があっても、omit が落ちないこと。"""
    source = tmp_path / 'in.jsonl'
    rows = [{'user': {'name': 'a', 'id': 1}}, {'user': None}, {'user': 'name'}]
    source.write_text(''.join(json.dumps(r) + '\n' for r in rows), encoding='utf-8')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)], output_file=str(output),
        list_actions=['omit:user.name'],
    )
    assert read_jsonl(output) == [{'user': {'id': 1}}, {'user': None}, {'user': 'name'}]

def test_cast_null_as_str_does_not_write_none_string(tmp_path: Path):
    """回帰テスト: null の as=str が、文字列 'None' にならないこと。"""
    source = tmp_path / 'in.jsonl'
    source.write_text('{"a": null}\n{"a": 1}\n', encoding='utf-8')
    output = tmp_path / 'out.jsonl'
    convert(
        input_files=[str(source)], output_file=str(output),
        list_actions=['cast:b=a:as=str', 'cast:c=a:as=str,default=x'],
        list_pick_columns=['b', 'c'],
    )
    assert read_jsonl(output) == [{'b': None, 'c': 'x'}, {'b': '1', 'c': '1'}]

def test_assign_format_with_nested_and_numbered_fields(tmp_path: Path):
    """回帰テスト: ネストした列と番号の列を、書式で使えること。"""
    output = tmp_path / 'out.jsonl'
    nested = tmp_path / 'nested.jsonl'
    nested.write_text('{"user": {"name": "a"}, "n": 3}\n', encoding='utf-8')
    convert(
        input_files=[str(nested)], output_file=str(output),
        list_actions=['assign-format:x={user.name}-{n:03d}-{user.age}'],
        list_pick_columns=['x'],
    )
    assert read_jsonl(output) == [{'x': 'a-003-__user.age__undefined__'}]
    numbered = tmp_path / 'numbered.csv'
    numbered.write_text('a,b\n', encoding='utf-8')
    convert(
        input_files=[str(numbered)], output_file=str(output), no_header=True,
        list_actions=['assign-format:x={1}/{0}'], list_pick_columns=['x'],
    )
    assert read_jsonl(output) == [{'x': 'b/a'}]

# --- 結合・比較・並べ替えの境界 -------------------------------------------

def test_merge_remaining_keeps_every_duplicated_row(tmp_path: Path):
    """回帰テスト: 重複を許した merge で、修正されなかった行が消えないこと。"""
    base = tmp_path / 'base.csv'
    base.write_text('id,v\n1,a\n1,b\n2,c\n2,d\n', encoding='utf-8')
    new = tmp_path / 'new.csv'
    new.write_text('id,v\n1,z\n', encoding='utf-8')
    modified = tmp_path / 'modified.jsonl'
    remaining = tmp_path / 'remaining.jsonl'
    merge(
        previous_files=[str(base)], modification_files=[str(new)], keys=['id'],
        allow_duplicate_conventional_keys=True,
        output_modified_data_file=str(modified),
        output_remaining_data_file=str(remaining),
    )
    assert [row['v'] for row in read_jsonl(modified)] == ['z']
    assert [row['v'] for row in read_jsonl(remaining)] == ['a', 'c', 'd']

def test_replacing_an_object_drops_its_old_columns(tmp_path: Path):
    """回帰テスト: オブジェクトを置き換えた結果が、CSV と JSON で一致すること。"""
    base = tmp_path / 'base.jsonl'
    base.write_text('{"id": 1, "u": {"a": 1, "b": 2}}\n', encoding='utf-8')
    new = tmp_path / 'new.jsonl'
    new.write_text('{"id": 1, "u": {"a": 9}}\n', encoding='utf-8')
    output = tmp_path / 'out.csv'
    merge(
        previous_files=[str(base)], modification_files=[str(new)], keys=['id'],
        merge_fields=['u'], output_base_data_file=str(output),
    )
    with open(output, encoding='utf-8', newline='') as f:
        rows = list(csv.DictReader(f))
    assert rows[0]['u.a'] == '9'
    assert 'u.b' not in rows[0]

def test_compare_reports_rows_without_compared_columns(tmp_path: Path):
    """回帰テスト: 比較する列を持たない行の追加と削除も報告すること。"""
    left = tmp_path / 'left.jsonl'
    left.write_text('{"id": 1}\n{"id": 2, "n": "a"}\n', encoding='utf-8')
    right = tmp_path / 'right.jsonl'
    right.write_text('{"id": 2, "n": "a"}\n{"id": 3}\n', encoding='utf-8')
    output = tmp_path / 'out.jsonl'
    compare(str(left), str(right), str(output), query_keys=['id'], compare_keys=['n'])
    assert read_jsonl(output) == [{'-key': '1'}, {'+key': '3'}]

def test_compare_warns_about_unknown_compare_columns(tmp_path: Path, capsys):
    """
    回帰テスト: どちらのファイルにも無い列を比べようとしたら警告すること。

    以前は列名を間違えると、警告なしに「差分 0」になっていた。
    """
    left = write_file(tmp_path / 'left.csv', 'id,score\n1,10\n')
    right = write_file(tmp_path / 'right.csv', 'id,score,extra\n1,20,x\n')
    output = tmp_path / 'out.jsonl'
    for keys, unfound in [
        (['scoer', 'score'], "['scoer']"),
        # NOTE: 片方にだけある列は差分として報告されるため、警告しない
        (['score', 'extra'], None),
    ]:
        compare(str(left), str(right), str(output), query_keys=['id'], compare_keys=keys)
        captured = capsys.readouterr()
        merged = ' '.join((captured.out + captured.err).split())
        assert ('warning: --compare column(s)' in merged) is (unfound is not None)
        assert unfound is None or unfound in merged
        assert len(read_jsonl(output)) == 1

def test_sort_numeric_handles_nan_and_huge_integers(tmp_path: Path):
    """回帰テスト: NaN で並びが崩れず、長い整数の大小を区別すること。"""
    source = tmp_path / 'in.csv'
    huge = '1' + '0' * 400
    values = [huge, '12345678901234568', '12345678901234567', '3', 'nan', '1.5', '2']
    source.write_text('n\n' + '\n'.join(values) + '\n', encoding='utf-8')
    output = tmp_path / 'out.csv'
    sort(
        input_files=[str(source)], sort_keys=['n'],
        output_file=str(output), numeric=True,
    )
    assert output.read_text(encoding='utf-8').split()[1:] == [
        '1.5', '2', '3', '12345678901234567', '12345678901234568', huge, 'nan',
    ]

# --- 集計と端末への表示 ---------------------------------------------------

def test_aggregate_nested_objects_in_arrays(tmp_path: Path):
    """回帰テスト: 配列の要素がさらにオブジェクトを持っていても集計できること。"""
    source = tmp_path / 'in.jsonl'
    source.write_text('{"a": [{"b": {"c": 1}}, {"b": {"c": 2}}]}\n', encoding='utf-8')
    output = tmp_path / 'out.json'
    aggregate(input_files=[str(source)], output_file=str(output))
    report = json.loads(output.read_text(encoding='utf-8'))
    assert report['aggregated']['a[].b.c']['count'] == {'1': 1, '2': 1}

def test_aggregate_keeps_counts_of_values_shown_alike(tmp_path: Path):
    """回帰テスト: 表示が同じになる値の件数が、上書きされて消えないこと。"""
    source = tmp_path / 'in.jsonl'
    values = ['x' * 120 + '1', 'x' * 120 + '2', 1, '1', None, 'null']
    source.write_text(
        ''.join(json.dumps({'v': v}) + '\n' for v in values), encoding='utf-8',
    )
    output = tmp_path / 'out.json'
    aggregate(input_files=[str(source)], output_file=str(output))
    count = json.loads(output.read_text(encoding='utf-8'))['aggregated']['v']['count']
    assert count == {
        'x' * 100 + '...': 1, 'x' * 100 + '... (2)': 1,
        '1': 1, '1 (2)': 1, 'null': 1, 'null (2)': 1,
    }

def test_column_names_with_brackets_are_shown_as_they_are(tmp_path: Path, capsys):
    """
    回帰テスト: 角括弧を含む列名が、表示から消えたり落ちたりしないこと。

    以前は rich の書式指定と解釈され、'重さ[kg]' の [kg] が消えていた。
    """
    source = tmp_path / 'in.csv'
    source.write_text('w[kg],[/x]\n1,2\n', encoding='utf-8')
    schema = tmp_path / 'schema.yaml'
    schema.write_text('columns:\n  "w[kg]":\n    enum: [2]\n', encoding='utf-8')
    aggregate(
        input_files=[str(source)], compare_columns=True,
        output_file=str(tmp_path / 'out.json'),
    )
    validate(input_files=[str(source)], schema_path=str(schema))
    convert(input_files=[str(source)], list_pick_columns=['w[kg]', 'no[kg]'])
    captured = capsys.readouterr()
    text = captured.out + captured.err
    assert text.count('w[kg]') >= 2
    assert '[/x]' in text
    assert 'no[kg]' in text

@pytest.mark.skipif(os.name == 'nt', reason='擬似端末を前提とする')
@pytest.mark.parametrize('args, returncode', [
    (['sort', 'in.csv', '--sort-keys', 'id'], 0),
    (['compare', 'in.csv', 'other.csv', '--query', 'id'], 0),
    (['compare', 'in.csv', 'in.csv', '--query', 'id'], 0),
    (['convert', 'missing.csv', '--output', 'out.csv'], 2),
])
def test_commands_on_a_terminal(tmp_path: Path, args: list[str], returncode: int):
    """
    回帰テスト: 端末で実行したときの表示が落ちず、カーソルが元に戻ること。
    """
    import pty
    (tmp_path / 'in.csv').write_text('id,v\n1,a\n', encoding='utf-8')
    (tmp_path / 'other.csv').write_text('id,v\n1,b\n', encoding='utf-8')
    master, slave = pty.openpty()
    process = subprocess.Popen(
        [sys.executable, '-m', 'tabpro.cli', *args],
        cwd=tmp_path, stdin=slave, stdout=slave, stderr=slave,
        env={**os.environ, 'TERM': 'xterm'},
    )
    os.close(slave)
    output = b''
    while True:
        try:
            chunk = os.read(master, 4096)
        except OSError:
            # NOTE: Linux では、相手側が閉じると EIO になる
            break
        if not chunk:
            break
        output += chunk
    os.close(master)
    assert process.wait() == returncode, output.decode('utf-8', 'replace')
    assert output.count(b'\x1b[?25l') > 0
    assert output.rfind(b'\x1b[?25h') > output.rfind(b'\x1b[?25l')

# --- データベース固有の型 -------------------------------------------------

def test_database_types_can_be_written_and_aggregated(tmp_path: Path, monkeypatch):
    """
    回帰テスト: 日時や固定小数点数の列を JSON に書け、集計できること。

    PostgreSQL などのドライバーは、これらを Python の型のまま返す。
    """
    import datetime
    import decimal
    from tabpro.core.io.extensions import io_dbq
    values = (datetime.datetime(2026, 1, 2, 3, 4), decimal.Decimal('1.10'))
    monkeypatch.setattr(
        io_dbq, 'iter_sqlalchemy_rows',
        lambda url, query: iter([(['at', 'price'], [values])]),
    )
    source = tmp_path / 'q.dbq'
    source.write_text('url: postgresql://host/db\nquery: SELECT 1\n', encoding='utf-8')
    expected = {'at': '2026-01-02 03:04:00', 'price': '1.10'}
    convert(input_files=[str(source)], output_file=str(tmp_path / 'out.jsonl'))
    assert read_jsonl(tmp_path / 'out.jsonl') == [expected]
    convert(input_files=[str(source)], output_file=str(tmp_path / 'out.json'))
    assert json.loads((tmp_path / 'out.json').read_text(encoding='utf-8')) == [expected]
    aggregate(input_files=[str(source)], output_file=str(tmp_path / 'report.json'))
    report = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    assert report['aggregated']['at']['type_count'] == {'datetime': 1}
    assert report['aggregated']['price']['count'] == {'1.10': 1}

def test_excel_duplicate_headers_resolve_last_wins(tmp_path: Path):
    """
    回帰テスト: 同じ列名が2つある Excel で、README のとおり後の列が優先されること。

    以前は2つ目が 'id.1' になり、入れ子の列と解釈されて、
    1つ目の値が {"1": ...} というオブジェクトに置き換わっていた。
    """
    import openpyxl
    book = openpyxl.Workbook()
    book.active.append(['id', 'id', 'x', 'x.1'])
    book.active.append(['a', 'b', 'c', 'd'])
    book.save(tmp_path / 'book.xlsx')
    rows = [dict(row.items()) for row in Loader(str(tmp_path / 'book.xlsx'), quiet=True)]
    # NOTE: 初めから 'x.1' という名前の列は、そのまま残す
    assert rows == [{'id': 'b', 'x': 'c', 'x.1': 'd'}]

# --- 壊れた入力・特殊な列名・途中の失敗 --------------------------------------

def shown_text(capsys) -> str:
    """端末への表示を、折り返しを取り除いて返す。"""
    captured = capsys.readouterr()
    return ' '.join((captured.out + captured.err).split())

def test_circled_digit_column_names(tmp_path: Path):
    """回帰テスト: '①' のような、int() で変換できない数字の列を指定できること。"""
    source = write_file(tmp_path / 'in.csv', '①,②\n1,2\n')
    convert(
        input_files=[str(source)],
        output_file=str(tmp_path / 'out.jsonl'),
        list_actions=['assign:a=②'],
        list_pick_columns=['①', 'a'],
    )
    assert read_jsonl(tmp_path / 'out.jsonl') == [{'①': '1', 'a': '2'}]
    row = Row.from_dict({'items': ['x']})
    assert '①' not in row and 'items.①' not in row
    row['items.①'] = 'y'
    assert row['items.①'] == 'y'

@pytest.mark.parametrize('output, filtered_out', [
    ('bad.xlsx', 'keep.csv'),
    ('keep.csv', 'bad.xlsx'),
])
def test_convert_keeps_both_outputs_when_one_cannot_be_written(
    tmp_path: Path, output: str, filtered_out: str,
):
    """回帰テスト: 片方の書き出しに失敗したら、もう片方の既存の出力も変えないこと。"""
    source = write_file(tmp_path / 'in.csv', 'id,a\n1,x\x01y\n2,x\x01y\n')
    write_file(tmp_path / 'keep.csv', 'OLD\n')
    with pytest.raises(ValueError, match='control characters'):
        convert(
            input_files=[str(source)],
            output_file=str(tmp_path / output),
            output_file_filtered_out=str(tmp_path / filtered_out),
            list_actions=['filter:id==1'],
        )
    assert (tmp_path / 'keep.csv').read_text(encoding='utf-8') == 'OLD\n'
    assert sorted(os.listdir(tmp_path)) == ['in.csv', 'keep.csv']

@pytest.mark.parametrize('bad', ['output_valid', 'output_invalid', 'report_file'])
def test_validate_keeps_every_output_when_one_cannot_be_written(tmp_path: Path, bad: str):
    """回帰テスト: どれか1つの書き出しに失敗したら、ほかの既存の出力も変えないこと。"""
    source = write_file(tmp_path / 'in.csv', 'id\n\x01\n1\x01\n')
    schema = write_file(
        tmp_path / 's.yaml', 'columns:\n  id:\n    pattern: "^1"\n',
    )
    outputs = {
        name: tmp_path / (name + ('.xlsx' if name == bad else '.csv'))
        for name in ['output_valid', 'output_invalid', 'report_file']
    }
    for path in outputs.values():
        write_file(path, 'OLD\n')
    with pytest.raises(ValueError, match='control characters'):
        validate(
            input_files=[str(source)],
            schema_path=str(schema),
            **{name: str(path) for name, path in outputs.items()},
        )
    for path in outputs.values():
        assert path.read_text(encoding='utf-8') == 'OLD\n'
    assert len(os.listdir(tmp_path)) == 5

def test_damaged_excel_and_deep_json_exit_2(tmp_path: Path):
    """
    回帰テスト: 一部が壊れた Excel と深すぎる JSON が、違反を表す 1 で終わらないこと。
    """
    import openpyxl
    import zipfile
    book = openpyxl.Workbook()
    book.active.append(['id'])
    book.active.append(['1'])
    book.save(tmp_path / 'ok.xlsx')
    write_file(tmp_path / 's.yaml', 'columns:\n  id:\n    required: true\n')
    names = []
    for number, part in enumerate([
        'xl/worksheets/sheet1.xml', 'xl/workbook.xml', 'xl/styles.xml',
    ]):
        names.append(f'cut{number}.xlsx')
        with (
            zipfile.ZipFile(tmp_path / 'ok.xlsx') as source,
            zipfile.ZipFile(tmp_path / names[-1], 'w') as target,
        ):
            for name in source.namelist():
                data = source.read(name)
                target.writestr(name, data[:len(data) // 2] if name == part else data)
    data = bytearray((tmp_path / 'ok.xlsx').read_bytes())
    with zipfile.ZipFile(tmp_path / 'ok.xlsx') as source:
        info = source.getinfo('xl/worksheets/sheet1.xml')
    start = info.header_offset + 30 + len(info.filename)
    data[start:start + 20] = b'\xff' * 20
    (tmp_path / 'deflate.xlsx').write_bytes(data)
    (tmp_path / 'ole.xls').write_bytes(bytes.fromhex('d0cf11e0a1b11ae1') + b'\0' * 1000)
    write_file(tmp_path / 'deep.jsonl', '{"a":' * 100000 + '1' + '}' * 100000)
    write_file(tmp_path / 'deep.json', '[' * 100000 + ']' * 100000)
    for name in [*names, 'deflate.xlsx', 'ole.xls', 'deep.jsonl', 'deep.json']:
        result = run_tabpro('validate', name, '--schema', 's.yaml', cwd=tmp_path)
        assert result.returncode == 2, result.stderr
        assert 'Traceback' not in result.stderr
        assert name in result.stderr.split('error: ')[1]

def make_nested(depth: int) -> dict:
    """キー a の下に、合わせて depth 段の入れ子を持つオブジェクトを作る。"""
    value: object = 1
    for _ in range(depth):
        value = {'a': value}
    assert isinstance(value, dict)
    return value

def test_deeply_nested_objects(tmp_path: Path):
    """回帰テスト: 深い入れ子を扱え、上限を超えたら場所を示すエラーになること。"""
    data = make_nested(100)
    source = write_file(tmp_path / 'in.jsonl', json.dumps(data) + '\n')
    convert(input_files=[str(source)], output_file=str(tmp_path / 'out.jsonl'))
    assert read_jsonl(tmp_path / 'out.jsonl') == [data]
    convert(input_files=[str(source)], output_file=str(tmp_path / 'out.csv'))
    convert(
        input_files=[str(tmp_path / 'out.csv')], output_file=str(tmp_path / 'back.jsonl'),
    )
    column = '.'.join('a' * 100)
    assert read_csv(tmp_path / 'out.csv') == [{column: '1'}]
    assert read_jsonl(tmp_path / 'back.jsonl')[0]['a']['a'] is not None
    sort(['a'], [str(source)], output_file=str(tmp_path / 'sorted.jsonl'))
    aggregate(input_files=[str(source)], output_file=str(tmp_path / 'report.json'))
    write_file(source, '{"a": 1}\n' + json.dumps(make_nested(101)) + '\n')
    with pytest.raises(ValueError, match=r'100 levels deep: line 2 of .*in\.jsonl'):
        convert(input_files=[str(source)], output_file=str(tmp_path / 'out.jsonl'))

def test_paths_and_names_with_brackets_are_shown_as_they_are(
    tmp_path: Path, capsys, monkeypatch,
):
    """
    回帰テスト: 角かっこを含むパスや列名が、表示の書式として解釈されないこと。

    '[/' の形を含むと、表示するだけで処理全体が落ちていた。
    """
    import openpyxl
    monkeypatch.setenv('COLUMNS', '300')
    monkeypatch.chdir(tmp_path)
    # NOTE: パスは 'z[/q]/…' になり、閉じる書式と同じ形になる
    folder = Path('z[') / 'q]'
    folder.mkdir(parents=True)
    write_file(folder / 'in.csv', 'id,a\n1,x\n\n')
    write_file(folder / 'in.jsonl', '{"id": "1", "a": "x"}\n\n')
    write_file(folder / 'in.json', '[{"id": "1"}]')
    (folder / 'sjis.csv').write_bytes('id\nテスト\n'.encode('cp932'))
    book = openpyxl.Workbook()
    book.active.append(['id'])
    book.active.append(['1'])
    book.create_sheet('other').append(['id'])
    book.save(folder / 'in.xlsx')
    write_file(folder / 's.yaml', 'columns:\n  id:\n  id:\nx[/y]: 1\n')
    write_file(folder / 'c.yaml', 'x[/y]: 1\nprocess:\n  split: "[/y]"\n  z[/y]: 1\n')
    for name in ['in.csv', 'in.jsonl', 'in.json', 'sjis.csv', 'in.xlsx']:
        for output in ['out.csv', 'out.json', 'out.jsonl', 'out.xlsx']:
            convert(
                input_files=[str(folder / name)],
                output_file=str(folder / output),
                output_file_filtered_out=str(folder / 'filtered.csv'),
                config_path=str(folder / 'c.yaml'),
                ignore_file_rows=['[/y]:0'],
                sheet='Sheet' if name == 'in.xlsx' else None,
            )
    convert(input_files=[str(folder / 'in.xlsx')], output_file=str(folder / 'out.csv'))
    convert(
        input_files=[str(folder / 'in.csv')], output_file=str(folder / 'out.csv'),
        all_sheets=True,
    )
    assert f'Loading CSV data from: {folder}/in.csv' in shown_text(capsys)
    validate(
        input_files=[str(folder / 'in.csv')],
        schema_path=str(folder / 's.yaml'),
        report_file=str(folder / 'report.csv'),
    )
    aggregate(
        input_files=[str(folder / 'in.csv')],
        output_file=str(folder / 'report.json'),
        list_keys_to_show_duplicates=['[/x]'],
    )
    assert "['[/x]'] were not found" in shown_text(capsys)
    compare(
        str(folder / 'in.csv'), str(folder / 'in.jsonl'),
        str(folder / 'diff.csv'), query_keys=['id'],
    )
    merge(
        [str(folder / 'in.csv')], [str(folder / 'in.jsonl')], ['id'],
        output_base_data_file=str(folder / 'merged.csv'), merge_fields=['[/x]'],
    )
    assert "['[/x]'] were not found" in shown_text(capsys)

@pytest.mark.parametrize('previous, modification, expected', [
    # オブジェクトを null や文字列で置き換える
    ({'a': {'b': 1, 'c': {'d': 2}}}, {'a': None}, {'a': ''}),
    ({'a': {'b': 1}}, {'a': 'x'}, {'a': 'x'}),
    ({'a': {'b': {'c': 1}, 'd': 2}}, {'a': {'b': 'x'}}, {'a.b': 'x', 'a.d': '2'}),
    # 値や配列をオブジェクトで置き換える
    ({'a': 'x'}, {'a': {'b': 1}}, {'a.b': '1'}),
    ({'a': [1]}, {'a': {'b': {'c': 1}}}, {'a.b.c': '1'}),
])
def test_merge_drops_columns_of_the_replaced_value(
    tmp_path: Path, previous: dict, modification: dict, expected: dict,
):
    """回帰テスト: 値の形が変わる修正で、CSV にだけ古い値の列が残らないこと。"""
    old = write_file(tmp_path / 'old.jsonl', json.dumps({'id': 1, **previous}) + '\n')
    new = write_file(tmp_path / 'new.jsonl', json.dumps({'id': 1, **modification}) + '\n')
    merge([str(old)], [str(new)], ['id'], output_base_data_file=str(tmp_path / 'out.csv'))
    rows = [
        {key: value for key, value in row.items() if not key.startswith('__staging__')}
        for row in read_csv(tmp_path / 'out.csv')
    ]
    assert rows == [{'id': '1', **expected}]

def test_merge_of_flat_tables_keeps_similar_column_names(tmp_path: Path):
    """CSV どうしの merge では、'Q1' の修正で 'Q1.1' の列の値を失わないこと。"""
    for header in ['id,Q1,Q1.1', 'id,Q1.1,Q1']:
        old = write_file(tmp_path / 'old.csv', f'{header}\n1,x,y\n')
        new = write_file(tmp_path / 'new.csv', 'id,Q1\n1,z\n')
        merge([str(old)], [str(new)], ['id'], output_base_data_file=str(tmp_path / 'out.csv'))
        row = read_csv(tmp_path / 'out.csv')[0]
        assert row['Q1'] == 'z'
        assert row['Q1.1'] in ('x', 'y')

def test_merge_warns_about_unknown_merge_fields(tmp_path: Path, capsys, monkeypatch):
    """回帰テスト: 修正のどの行にも無い --merge-fields の列を警告すること。"""
    monkeypatch.setenv('COLUMNS', '300')
    old = write_file(tmp_path / 'old.csv', 'id,a,b\n1,x,y\n2,x,y\n')
    new = write_file(tmp_path / 'new.jsonl', '{"id": 1, "a": "z"}\n{"id": 2, "b": "z"}\n')
    output = str(tmp_path / 'out.jsonl')
    merge(
        [str(old)], [str(new)], ['id'], output_base_data_file=output,
        merge_fields=['a', 'aa', 'b'],
    )
    assert "--merge-fields column(s) ['aa'] were not found" in shown_text(capsys)
    merge(
        [str(old)], [str(new)], ['id'], output_base_data_file=output,
        merge_fields=['a', 'b'],
    )
    assert 'warning' not in shown_text(capsys)

def test_unknown_action_options_are_warned(csv_file: Path, tmp_path: Path, capsys, monkeypatch):
    """回帰テスト: アクションのオプション名の間違いを警告すること。"""
    monkeypatch.setenv('COLUMNS', '400')
    options = dict(
        input_files=[str(csv_file)], output_file=str(tmp_path / 'out.jsonl'),
    )
    actions = ['cast:score=score:as=str,defualt=0,requird', 'omit:note:purge']
    convert(list_actions=actions, **options)
    shown = shown_text(capsys)
    assert "unknown option(s) ['defualt', 'requird'] of the action" in shown
    assert 'supported: as, required, default' in shown
    assert shown.count('unknown option') == 1
    convert(list_actions=actions, no_warnings=True, **options)
    assert 'unknown option' not in shown_text(capsys)

def test_documented_action_options_are_known(csv_file: Path, tmp_path: Path, capsys):
    """README の表にあるオプションでは、警告しないこと。"""
    convert(
        input_files=[str(csv_file)],
        output_file=str(tmp_path / 'out.jsonl'),
        list_actions=[
            'assign:a=name:default=x,required,ignore-empty',
            'assign-constant:b=1:type=int',
            'assign-id:c=name:context=score,reverse=false',
            'cast:d=score:as=int,required,default=0',
            'split:e=name:delimiter=l',
            'join:f=e:delimiter=-',
            'parse:g=score:as=literal,required,default=1',
            'parse-json:h=score:required',
            'push:e=name:condition=name',
            'replace:i=name:old=a,new=b,count=1,recursive',
            'replace-string:j=name:old=a,new=b',
            'omit:note:purge',
        ],
    )
    assert 'unknown option' not in shown_text(capsys)

def test_config_rejects_python_objects(csv_file: Path, tmp_path: Path):
    """回帰テスト: 設定ファイルで、Python のオブジェクトを作るタグを受け付けないこと。"""
    import yaml
    config = write_file(
        tmp_path / 'c.yaml',
        'process:\n  assign_constants:\n    x: !!python/tuple [1, 2]\n',
    )
    with pytest.raises(yaml.YAMLError, match='python/tuple'):
        convert(
            input_files=[str(csv_file)],
            output_file=str(tmp_path / 'out.jsonl'),
            config_path=str(config),
        )
    assert not (tmp_path / 'out.jsonl').exists()

def test_sheet_can_be_chosen_in_every_command(tmp_path: Path):
    """sort・merge・compare でも --sheet と --all-sheets を使えること。"""
    import openpyxl
    for name, label in [('a.xlsx', 'x'), ('b.xlsx', 'y')]:
        book = openpyxl.Workbook()
        book.active.append(['id', 'label'])
        book.active.append(['3', 'first'])
        sheet = book.create_sheet('second')
        sheet.append(['id', 'label'])
        sheet.append(['2', label])
        sheet.append(['1', label])
        book.save(tmp_path / name)
    def run(*args: str) -> list[dict]:
        result = run_tabpro(*args, 'out.jsonl', cwd=tmp_path)
        assert result.returncode == 0, result.stderr
        assert 'warning' not in result.stderr
        return read_jsonl(tmp_path / 'out.jsonl')
    rows = run('sort', 'a.xlsx', '-K', 'id', '--sheet', 'second', '-O')
    assert rows == [{'id': '1', 'label': 'x'}, {'id': '2', 'label': 'x'}]
    rows = run('sort', 'a.xlsx', '-K', 'id', '--all-sheets', '-O')
    assert [row['id'] for row in rows] == ['1', '2', '3']
    rows = run(
        'merge', '--old', 'a.xlsx', '--new', 'b.xlsx', '-K', 'id',
        '--sheet', 'second', '--output-base',
    )
    assert [row['label'] for row in rows] == ['y', 'y']
    rows = run('compare', 'a.xlsx', 'b.xlsx', '-Q', 'id', '--sheet', 'second', '-O')
    assert [row['key'] for row in rows] == ['1', '2']
    rows = run('compare', 'a.xlsx', 'b.xlsx', '-Q', 'id', '--all-sheets', '-O')
    assert [row['key'] for row in rows] == ['1', '2']

def read_header(path: Path) -> list[str]:
    """CSV の見出しを読み、データの行が無いことを確認する。"""
    with open(path, 'r', encoding='utf-8', newline='') as f:
        rows = list(csv.reader(f))
    assert len(rows) == 1
    return rows[0]

def test_header_is_written_without_rows(tmp_path: Path):
    """回帰テスト: sort・merge・validate も、1行も書かないときに見出しを書くこと。"""
    empty = write_file(tmp_path / 'empty.csv', 'id,a,a\n')
    sort(['id'], [str(empty)], output_file=str(tmp_path / 'out.csv'))
    assert read_header(tmp_path / 'out.csv') == ['id', 'a']
    sort(['id'], [str(empty)], output_file=str(tmp_path / 'out.xlsx'))
    assert pd_columns(tmp_path / 'out.xlsx') == ['id', 'a']
    base = write_file(tmp_path / 'base.csv', 'id,a\n1,x\n')
    new = write_file(tmp_path / 'new.csv', 'id,a,added\n1,y,z\n')
    # NOTE: 行がある場合と同じ見出しになる
    merge(
        [str(base)], [str(new)], ['id'],
        output_modified_data_file=str(tmp_path / 'modified.csv'),
        output_remaining_data_file=str(tmp_path / 'remaining.csv'),
    )
    merge(
        [str(base)], [str(empty)], ['id'],
        output_remaining_data_file=str(tmp_path / 'all.csv'),
    )
    expected = list(read_csv(tmp_path / 'all.csv')[0])
    assert expected[:2] == ['id', 'a']
    assert read_header(tmp_path / 'remaining.csv') == expected
    merge(
        [str(empty)], [str(empty)], ['id'],
        output_base_data_file=str(tmp_path / 'merged.csv'),
    )
    assert read_header(tmp_path / 'merged.csv') == expected
    for schema_text, source in [('{}', base), ('{type: int}', new)]:
        schema = write_file(tmp_path / 's.yaml', f'columns:\n  a: {schema_text}\n')
        validate(
            input_files=[str(source)], schema_path=str(schema),
            output_valid=str(tmp_path / 'valid.csv'),
            output_invalid=str(tmp_path / 'invalid.csv'),
            report_file=str(tmp_path / 'report.csv'),
        )
        if source == base:
            # NOTE: 違反があるときと同じ見出しになる
            header = read_header(tmp_path / 'report.csv')
            assert (tmp_path / 'invalid.csv').read_bytes() == b''
        else:
            assert header == list(read_csv(tmp_path / 'report.csv')[0])
            assert read_header(tmp_path / 'valid.csv') == ['id', 'a', 'added']

def pd_columns(path: Path) -> list[str]:
    """Excel の見出しを読む。"""
    import openpyxl
    return [cell.value for cell in openpyxl.load_workbook(path).active[1]]

def test_config_filter_operators(tmp_path: Path):
    """回帰テスト: 設定ファイルの empty と not-empty で、value を省略できること。"""
    source = write_file(tmp_path / 'in.csv', 'id,a\n1,x\n2,\n')
    config = tmp_path / 'c.yaml'
    for operator, expected in [('empty', ['2']), ('not-empty', ['1'])]:
        write_file(
            config, f'process:\n  filter:\n    - {{field: a, operator: {operator}}}\n',
        )
        convert(
            input_files=[str(source)], output_file=str(tmp_path / 'out.jsonl'),
            config_path=str(config),
        )
        assert [row['id'] for row in read_jsonl(tmp_path / 'out.jsonl')] == expected
    for item, message in [
        ("{field: a, operator: '=='}", 'value is required'),
        # NOTE: 知らない演算子は、行が無くても設定を読む時点で誤りになる
        ("{field: a, operator: '=>', value: 1}", 'Unsupported operator: =>'),
    ]:
        write_file(config, f'process:\n  filter:\n    - {item}\n')
        with pytest.raises(ValueError, match=message):
            convert(
                input_files=[str(write_file(tmp_path / 'empty.csv', 'id,a\n'))],
                output_file=str(tmp_path / 'out.jsonl'),
                config_path=str(config),
            )

def test_pick_column_with_an_equal_sign(tmp_path: Path):
    """回帰テスト: '=' を含む列を、名前を変えて取り出せること。"""
    source = write_file(tmp_path / 'in.csv', 'a=b\n1\n')
    convert(
        input_files=[str(source)], output_file=str(tmp_path / 'out.jsonl'),
        list_pick_columns=['x=a=b'],
    )
    assert read_jsonl(tmp_path / 'out.jsonl') == [{'x': '1'}]

@pytest.mark.parametrize('query, is_allowed', [
    ("SELECT 'a;b' AS x", True),
    ("SELECT 'it''s;' AS \"x;y\";", True),
    ("SELECT 'a -- b;c' AS x -- d;e", True),
    ("/* a;b */ SELECT 1 /* it's */ + 2 -- it's", True),
    ("SELECT 'a'; SELECT 'b'", False),
    # 文字列の中の -- や /* を、コメントの始まりとみなさない
    ("SELECT '--'; SELECT 2", False),
    ("SELECT '/*'; SELECT 2 --*/", False),
    # 閉じていない引用符や、終わりがデータベースによって変わる引用符
    ("SELECT 'a; SELECT 2", False),
    ("SELECT '\\''; SELECT ' 2'", False),
    ("SELECT $$'$$; SELECT ' 2'", False),
    ("SELECT [it's]; SELECT ' 2'", False),
    ("SELECT 1 /* /* */ ' */; SELECT ' 2'", False),
])
def test_dbq_single_statement_check(query: str, is_allowed: bool):
    """回帰テスト: 文字列の中の ';' を許し、2つ目の命令は見落とさないこと。"""
    from tabpro.core.io.extensions.io_dbq import ensure_read_only
    if is_allowed:
        ensure_read_only(query)
    else:
        with pytest.raises(QuerySpecError, match='single statement'):
            ensure_read_only(query)

def test_schema_duplicate_keys_are_warned(tmp_path: Path, capsys, monkeypatch):
    """回帰テスト: スキーマに同じ列を2回書いたことを警告すること。"""
    from rich.console import Console
    monkeypatch.setenv('COLUMNS', '300')
    schema = write_file(
        tmp_path / 's.yaml', 'columns:\n  n: {type: int}\n  m: {}\n  n: {}\n',
    )
    load_schema(str(schema), console=Console())
    assert "duplicate key(s) ['n']; the last value wins" in shown_text(capsys)
    load_schema(str(schema), console=Console(), no_warnings=True)
    assert 'duplicate' not in shown_text(capsys)
    # NOTE: '<<' で取り込んだ規則の上書きは、重複ではない
    write_file(
        schema,
        'columns:\n  a: &base {type: int, required: true}\n'
        '  b: {<<: *base, required: false}\n  c: *base\n',
    )
    columns = load_schema(str(schema), console=Console()).columns
    assert 'duplicate' not in shown_text(capsys)
    assert [column.required for column in columns] == [True, False, True]

@pytest.mark.parametrize('name', ['in.csv', 'in.tsv', 'in.json', 'in.jsonl'])
@pytest.mark.parametrize('encoding, bom', [
    ('utf-8', b'\xef\xbb\xbf'), ('UTF8', b'\xef\xbb\xbf'), ('utf-8', b''),
    ('utf-16-le', b'\xff\xfe'), ('utf-16-be', b'\xfe\xff'), ('utf-16-le', b''),
])
def test_explicit_encoding_skips_the_bom(
    tmp_path: Path, name: str, encoding: str, bom: bytes,
):
    """回帰テスト: 文字コードを明示しても、BOM が先頭の列名に付かないこと。"""
    text = {
        'in.csv': 'id,a\n1,あ\n', 'in.tsv': 'id\ta\n1\tあ\n',
        'in.json': '[{"id": "1", "a": "あ"}]', 'in.jsonl': '{"id": "1", "a": "あ"}\n',
    }[name]
    (tmp_path / name).write_bytes(bom + text.encode(encoding))
    rows = [
        dict(row.items())
        for row in Loader(str(tmp_path / name), quiet=True, encoding=encoding)
    ]
    assert rows == [{'id': '1', 'a': 'あ'}]

@pytest.mark.skipif(sys.platform == 'win32', reason='POSIX のシグナルを使うため')
@pytest.mark.parametrize('name, returncode, message', [
    ('SIGINT', 130, 'interrupted'),
    ('SIGTERM', 143, 'terminated'),
])
def test_stopping_by_a_signal_cleans_up(
    tmp_path: Path, name: str, returncode: int, message: str,
):
    """回帰テスト: 途中で止めても、書きかけのファイルとトレースバックが残らないこと。"""
    import signal
    import time
    # NOTE: 書き手が閉じるまで読み終わらない入力で、変換を途中で待たせる
    os.mkfifo(tmp_path / 'in.jsonl')
    write_file(tmp_path / 'out.jsonl', 'OLD\n')
    process = subprocess.Popen(
        [
            sys.executable, '-m', 'tabpro.cli', 'convert', 'in.jsonl',
            '--encoding', 'cp932', '--output', 'out.jsonl',
        ],
        cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        # NOTE: テストを背景で動かすと、SIGINT を無視する設定が引き継がれる
        preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
    )
    try:
        deadline = time.monotonic() + 30
        while not list(tmp_path.glob('.out.jsonl.*.tmp')):
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        process.send_signal(getattr(signal, name))
        _, stderr = process.communicate(timeout=30)
    finally:
        process.kill()
    assert process.returncode == returncode, stderr
    assert b'Traceback' not in stderr
    assert stderr.decode('utf-8').strip().endswith(message)
    assert sorted(os.listdir(tmp_path)) == ['in.jsonl', 'out.jsonl']
    assert (tmp_path / 'out.jsonl').read_text(encoding='utf-8') == 'OLD\n'
