import codecs
import os
import re
from typing import Any, Generator, Protocol

from rich.console import Console
from rich.markup import escape

from ...classes.row import Row

# NOTE:
#   エンコーディングを明示しない場合の自動判定候補。
#   utf-8-sig は BOM 無しの UTF-8 もそのまま読めるため既定の第一候補。
#   utf-8-sig で失敗した場合は日本語環境で多い cp932 (Shift-JIS)、
#   euc-jp の順に試す。
FALLBACK_CANDIDATE_ENCODINGS = ['utf-8-sig', 'cp932', 'euc-jp']

# ひらがなと全角カタカナ
regex_kana = re.compile('[\u3041-\u3096\u30a1-\u30fa]')

def scan_text(
    input_file: str,
    encoding: str,
    pattern: re.Pattern | None = None,
) -> bool:
    '''
    ファイル全体をデコードし、パターンに一致する文字があるかを返す。

    Args:
        input_file: 検査対象のファイルパス。
        encoding: デコードに用いるエンコーディング。
        pattern: 探す文字の正規表現。

    Returns:
        一致する文字があれば True。

    Raises:
        UnicodeDecodeError: デコードできなかった場合。
    '''
    found = False
    # NOTE:
    #   open(text mode) でなくバイナリ読み込み + incremental
    #   decoder を使うことで、巨大ファイルでもメモリを
    #   消費せずに検査できる。
    with open(input_file, 'rb') as f:
        decoder = codecs.getincrementaldecoder(encoding)()
        while True:
            chunk = f.read(65536)
            text = decoder.decode(chunk, not chunk)
            if pattern is not None and not found:
                found = pattern.search(text) is not None
            if not chunk:
                return found

def is_euc_jp_with_kana(input_file: str) -> bool:
    '''EUC-JP として全体を読め、仮名を含むかを判定する。'''
    try:
        return scan_text(input_file, 'euc-jp', regex_kana)
    except UnicodeDecodeError:
        return False

def detect_text_encoding(
    input_file: str,
    console: Console | None = None,
    quiet: bool = False,
    candidates: list[str] = FALLBACK_CANDIDATE_ENCODINGS,
) -> str:
    '''
    入力ファイルを実際にデコードし、使えるエンコーディングを返す。

    NOTE:
        ファイル全体をチャンク単位でデコード検査するため、行データは
        メモリに保持しない。エンコーディングを明示指定した場合
        (--encoding) はこの関数を経由せず厳格に扱うため、
        この自動判定は既定の読み込みでのみ行われる。

    Args:
        input_file: 検査対象のファイルパス。
        console: 警告の出力先。
        quiet: 警告を抑制するかどうか。
        candidates: 試行するエンコーディングの候補 (先頭が既定)。

    Returns:
        ファイル全体をデコードできた最初のエンコーディング名。

    Raises:
        ValueError: どの候補でもデコードできなかった場合。
    '''
    # NOTE:
    #   BOM 付きの UTF-16 は、cp932 としても「読めて」しまい、
    #   壊れた値になるか、1行も無いものとして扱われていた。
    #   BOM があれば確実に見分けられるので、そのまま UTF-16 として読む。
    #   UTF-32 (LE) の BOM は、UTF-16 (LE) の BOM で始まる。
    with open(input_file, 'rb') as f:
        head = f.read(4)
    if head == codecs.BOM_UTF32_LE:
        raise ValueError(
            f'{input_file} looks like UTF-32, which is not detected '
            f'automatically. Specify it with --encoding utf-32'
        )
    if head.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        try:
            scan_text(input_file, 'utf-16')
        except UnicodeDecodeError as e:
            raise ValueError(
                f'{input_file} starts like UTF-16, but could not be '
                f'decoded as such ({e.reason}). If you know the encoding, '
                f'specify it with --encoding'
            ) from e
        return 'utf-16'
    for encoding in candidates:
        try:
            scan_text(input_file, encoding)
            # NOTE:
            #   EUC-JP の文章の多くは、半角カナの並びとして cp932 でも
            #   読めてしまう。EUC-JP として読むと仮名が現れる場合は、
            #   EUC-JP の文章とみなす (半角カナの並びの長さが全て偶数で、かつ
            #   仮名の位置に「､」「･」が来る Shift-JIS のデータだけを取り違える)。
            if (
                encoding == 'cp932'
                and 'euc-jp' in candidates
                and is_euc_jp_with_kana(input_file)
            ):
                encoding = 'euc-jp'
            if (
                encoding != candidates[0]
                and not quiet
                and console is not None
            ):
                console.log(
                    f'[yellow]warning: {escape(str(input_file))} is not decodable '
                    f'as {candidates[0]}; reading it as {encoding}[/yellow]'
                )
            return encoding
        except UnicodeDecodeError:
            continue
    raise ValueError(
        f'{input_file} could not be decoded with any candidate encoding '
        f'({", ".join(candidates)}). If you know the encoding, '
        f'specify it with --encoding (e.g. cp932)'
    )

# NOTE: 文字コードを明示されたときに、BOM を読み飛ばす文字コードへ読み替える
BOM_ENCODINGS = {
    'utf-8': (codecs.BOM_UTF8, 'utf-8-sig'),
    'utf-16-le': (codecs.BOM_UTF16_LE, 'utf-16'),
    'utf-16-be': (codecs.BOM_UTF16_BE, 'utf-16'),
}

def skip_bom(
    input_file: str,
    encoding: str,
) -> str:
    '''
    BOM で始まるファイルなら、BOM を読み飛ばす文字コードの名前を返す。

    NOTE:
        utf-8 と明示すると、BOM が先頭の列名の一部になり、画面では同じに
        見えるのに、その列を指定できなかった。

    Args:
        input_file: 入力ファイルのパス。
        encoding: 明示された文字コード。

    Returns:
        読み込みに用いる文字コードの名前。
    '''
    bom, encoding_with_bom = BOM_ENCODINGS.get(
        codecs.lookup(encoding).name, (None, encoding),
    )
    if bom is None:
        return encoding
    with open(input_file, 'rb') as f:
        return encoding_with_bom if f.read(len(bom)) == bom else encoding

def to_row(
    data: dict,
    where: str,
) -> Row:
    '''
    読み込んだオブジェクトを Row にする。できなければ、場所を示すエラーにする。

    Args:
        data: 1行分のオブジェクト。
        where: エラーに示す場所。

    Returns:
        1行分の Row。

    Raises:
        ValueError: 入れ子が深すぎる場合。
    '''
    try:
        return Row.from_dict(data)
    except ValueError as e:
        raise ValueError(f'{e}: {where}') from e

class LoaderType(Protocol):
    def __call__(self, input_file: str, **kwargs: Any) -> Generator[Row, None, None]:
         ...

dict_loaders: dict[str, LoaderType] = {}
def register_loader(
    ext: str,
):
    def decorator(loader):
        dict_loaders[ext] = loader
        return loader
    return decorator

def get_loader(
    input_file: str,
):
    # NOTE: DATA.CSV のような大文字の拡張子も受け付ける
    ext = os.path.splitext(input_file)[1].lower()
    if ext not in dict_loaders:
        raise ValueError(f'Unsupported file type: {ext}')
    loader = dict_loaders[ext]
    return loader

def load(
    input_file: str,
    **kwargs,
):
    loader = get_loader(input_file)
    return loader(input_file, **kwargs)
