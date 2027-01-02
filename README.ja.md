# TabPro — 表データの加工ツール

TabPro は、表データを整形するためのコマンドラインツールです。想定しているのは、
**人が手で作ったデータ**です。回収した Excel では、列の名前が変わっていたり、
列が勝手に足されていたり、仕様に合わない行や、書式の違う値が混ざっていたりします。
TabPro は、そうした異常を見つけて分け、残りを変換し、JSON や JSON Lines で
納品できる形にします。

入力がすでに整っていて、機械が出力したものなら、
[Miller](https://github.com/johnkerl/miller)・[csvkit](https://csvkit.readthedocs.io/)・
[DuckDB](https://duckdb.org/) のほうが速くて便利です。TabPro は、処理の速さや
機能の多さでこれらと競うものではありません。

English version is available in [README.md](README.md).

## インストール

```bash
pip install tabpro
```

Python 3.11 以降が必要です。

## 対応している形式

| 形式 | 拡張子 | 読み込み | 書き出し |
|---|---|:-:|:-:|
| CSV | `.csv` | ✓ | ✓ |
| TSV | `.tsv` | ✓ | ✓ |
| Excel | `.xlsx` | ✓ | ✓ |
| Excel（旧形式） | `.xls` | ✓ | |
| JSON | `.json` | ✓ | ✓ |
| JSON Lines | `.jsonl` | ✓ | ✓ |
| SQL のクエリ | `.dbq` | ✓ | |

形式は拡張子で決まるので、出力のファイル名を書くだけで変換できます。

```bash
tabpro convert annotations.xlsx --output delivery.jsonl
```

CSV・TSV・JSON Lines の空行は読み飛ばし、その行番号を警告に出します。読み飛ばした行は、行数に数えません。

Excel のセルは文字列として読みます。日付や桁の多い数が、気付かないうちに別の値へ
解釈されるのを防ぐためです。`.xls` は読めますが、書き出せません（旧形式を書き出せて、
今も保守されているライブラリが無いため）。`.xlsx` で書き出してください。

シートが複数あるブックでは、表示されている最初のシートだけを読みます。残りを黙って
捨てることはせず、次のように知らせます。

```
warning: book.xlsx has 3 sheets; reading only 'first' and skipping
['second', 'third']. Use --sheet to choose one, or --all-sheets to read them all.
```

`--sheet 名前` でシートを1つ選べます。`--all-sheets` を付けると、表示されている
すべてのシートを順に読み、各行がどのシートから来たかをステージング領域に記録します。
どちらも、すべてのコマンドで使えます。`merge` と `compare` では Excel の入力すべてに
効くので、シートの名前が違うときは、先に `convert` で片方を取り出してください。

入れ子の JSON の値は、CSV・TSV・Excel に書き出すときにドット区切りの列
（`user.name`）へ展開し、JSON・JSON Lines に書き戻すときに入れ子へ戻します。
列名の先頭と末尾のドット、続けて並んだドットは区切りとみなさないので、`No.` や
`.NET` はそのままの列名になります。

行によって列が違っていてもかまいません（JSON の入力や、複数の入力ファイルなど）。
CSV・TSV に書き出すときは、最初の行に無い列を見出しの末尾に足して警告し、その列の
無い行は空にします。`--pick` を指定した場合は、その順に並べます。

## データベースから読む

`.dbq` ファイルにクエリを書くと、入力ファイルを渡せる場所ならどこでも使えます。
マスターの表を先に書き出さなくても、アノテーションと突き合わせられます。

```yaml
# master.dbq
url: sqlite:///master.db
query: |
  SELECT id, name, status
  FROM customers
  WHERE status = 'active'
```

```bash
tabpro merge --previous master.dbq --new annotations.xlsx --keys id \
  --output-remaining still_to_do.jsonl
```

接続先をコマンドラインではなくファイルに書くのは、意図した設計です。引数に URL を
書くと、パスワードごとシェルの履歴や `ps` の出力に残ります。`url` と `query` の
`${VAR}` は環境変数の値に置き換わるので、認証情報をファイルに書く必要もありません。
変数が設定されていなければ、`${DB_PASSWORD}` という文字列をそのままサーバーへ
送らずに、エラーにします。ログに出る URL では、認証情報を伏せます。

**受け付けるのは、読み取りだけのクエリです。** `SELECT` か `WITH` で始まる1つの文に
限るので、`.dbq` の書き間違いでデータが消えることはありません。SQLite は、接続自体も
読み取り専用で開きます。

SQLite は標準ライブラリだけで使えます。ほかのデータベースには SQLAlchemy を使うので、
追加でインストールしてください。

```bash
pip install "tabpro[sql]"
```

```yaml
url: postgresql+psycopg://${DB_USER}:${DB_PASSWORD}@db.internal/records
query: SELECT id, name FROM customers
```

行は一度に全部取得せず、まとまった数ずつカーソルから読みます。

## ステージング領域

最初にここだけは読んでください。アクションを書いたのに何も起きないように見える
理由が、この仕組みにあります。

どの行にも、`__staging__` という隠れた領域があります。**アクションの結果は、行そのもの
ではなくステージング領域に書かれ、行を書き出す直前に捨てられます。**

そのため、次のコマンドの出力は入力と同じ内容になります。

```bash
# 型の変換は行われるが、結果はステージング領域と一緒に捨てられる
tabpro convert input.csv --do 'cast:score=score:as=int' --output out.jsonl
```

ステージング領域の値を出力に入れるには `--pick` を使います。`--pick` は、出力する列と
その順番の指定も兼ねます。

```bash
tabpro convert input.csv \
  --do 'cast:score=score:as=int' \
  --pick id score \
  --output out.jsonl
```

```json
{"id": "1", "score": 10}
```

この仕組みにより、途中の値が納品物に混ざりません。変換に必要な作業用の値をいくつ
作っても、結果に含めるものだけを最後に指定できます。

`--pick` では列の名前も変えられます。新しい名前を左に書きます。

```bash
tabpro convert input.csv --pick 'user_id=id' 'display_name=name' --output out.jsonl
```

アクションが項目を参照するときは、次の順に探します。

1. `__staging__.<名前>` — 前のアクションが作った値
2. `<名前>` — 行そのものの列
3. `__staging__.__input__.<名前>` — どのアクションも適用していない、元の入力の値

この順番なので、アクションをつなげると、前のアクションの結果を次のアクションが
使えます。

ステージング領域を捨てずに中身を見るには、`--output-debug` を付けます。

### 行の出どころをたどる

`convert` と `merge` は、行がどのファイルのどの行から来たかをステージング領域に
記録します（行の番号は、見出しを除いて 0 から数えます）。`validate` と `sort` は
記録を足さず、入力が持っている記録を引き継ぎます。
**すでに記録を持っている行では、その記録を残します**。途中で通ったファイルの名前で
上書きしません。そのため、処理を何段つなげても最初の出どころを最後まで持ち運べ、
最後の段でだけ落とせます。

```bash
tabpro merge --previous base.xlsx --new corrections.xlsx --keys id \
  --use-staging --output-base merged.jsonl        # 出どころを記録する

tabpro convert merged.jsonl --output-debug \
  --do 'cast:score=score:as=int' --output checked.jsonl   # 出どころは残る

tabpro convert checked.jsonl --output delivery.jsonl      # 出どころを落とす
```

`merge` は、既定では元の表の行の出どころを記録します。`--use-staging` を付けると、
修正された行の出どころは、修正のファイルになります。`validate` も出どころを引き継ぐ
ので、入力に記録があれば、不合格の行には、どこから来たかと何が悪いかの両方が残ります。
記録が無いときは、`--report` を使えば、違反ごとにファイル名と行の番号が分かります。

## コマンド

どのコマンドも、サブコマンドと単独の実行ファイルの両方で使えます
（`tabpro convert` = `tabpro-convert` = `convert-tables`）。
`--help`、`--verbose` / `-v`、`--version` / `-V` はすべてのコマンドで使えます。

すべてのコマンドに共通するオプションは次のとおりです。

| オプション | 説明 |
|---|---|
| `--limit` | 各入力ファイルの先頭 N 行だけを読む（`merge` と `compare` では両側に効く） |
| `--encoding` | CSV・TSV・JSON・JSONL の文字コード。既定では UTF-8（BOM 付きも可）・BOM 付きの UTF-16・Shift-JIS・EUC-JP から自動で判定する。指定すると、その文字コードだけで読む |
| `--sheet` | 読む Excel のシート（既定は、表示されている最初のシート） |
| `--all-sheets` | Excel の、表示されているすべてのシートを読む |

### convert — 変換と形式の変更

```bash
tabpro convert [オプション] <入力ファイル>... --output <出力ファイル>
```

| オプション | 説明 |
|---|---|
| `--output-file`, `--output`, `-O` | 出力ファイル |
| `--output-file-filtered-out`, `--output-filtered-out`, `-f` | フィルターで外れた行を捨てずに、このファイルへ書く |
| `--config`, `-c` | YAML の設定ファイル |
| `--do-actions`, `--actions`, `--do` | 適用するアクション（後述） |
| `--pick-columns`, `--pick` | 出力する列。`新=旧` で名前を変えられる |
| `--action-delimiter` | アクションの文字列の区切り（既定は `:`） |
| `--ignore-file-rows`, `--ignore` | 読み飛ばす行。`ファイル:番号` で指定する。番号は見出しを除いて 0 から数える（最初のデータの行が 0） |
| `--no-header` | CSV・TSV に見出しの行が無いものとして読む。列名は `0`・`1`・… になる |
| `--output-debug` | ステージング領域を出力に残す |
| `--no-warnings`, `--no-warn` | 警告を出さない（設定ファイルの問題、アクションの未知のオプション、どの行にも当たらなかった `--ignore` と `--pick`） |

入力ファイルを複数渡すと、つなげて処理します。問題のあるデータを仕分けるときは
`--output-file-filtered-out` を使ってください。フィルターで外れた行が消えずに
別のファイルへ残り、後から調べられます。

1行も残らなかった場合も、CSV・TSV・Excel の出力には見出しを書きます。見出しは
`--pick` の列で、指定が無ければ入力の列です。フィルターで外れた行を書くファイルは、
外れた行が無ければ空になります。

### merge — 手作業の修正を元の表に反映する

```bash
tabpro merge --previous <元の表>... --new <修正>... --keys <キー>... [オプション]
```

`--keys` の列で行を対応付けます。修正のファイルにある項目は、対応する元の行の
同じ項目をすべて上書きします。

| オプション | 説明 |
|---|---|
| `--previous-files`, `--previous`, `--old`, `-P` | 元の表のファイル |
| `--modification-files`, `--new`, `-M` | 修正の入ったファイル |
| `--keys`, `-K` | 主キーの列 |
| `--merge-fields` | 反映する項目を限る（既定は、修正のファイルのすべての項目）。修正のどの行にも無い項目は警告する |
| `--output-base-data-file`, `--output-base` | 修正を反映した、元の表の全行 |
| `--output-modified-data-file`, `--output-modified` | 修正された行だけ |
| `--output-remaining-data-file`, `--output-remaining` | 修正**されなかった**行だけ |
| `--ignore-not-found` | 元の表にキーの無い修正の行を、エラーにせず読み飛ばす |
| `--allow-duplicate-conventional-keys` | 元の表でのキーの重複を許す |
| `--allow-duplicate-modification-keys` | 修正のファイルでのキーの重複を許す |
| `--merge-staging`, `--use-staging` | ステージング領域も反映する |

まだ誰も確認していない行は、`--output-remaining-data-file` で取り出せます。1行も
無い場合も、CSV・TSV・Excel の出力には見出しを書きます。

> **`--merge-staging` は、ステージング領域を丸ごと置き換えます。** 反映後の
> `__staging__.__file__` は、元の表ではなく修正のファイルを指します。現時点の仕様で、
> 出どころの扱いを見直すときに変わる可能性があります。

`merge` の出力には、各行の出どころ（元のファイルと行の番号）を入れた `__staging__` が
残ります。`convert` は入力が持っている出どころを保つので、処理の途中に `merge` が
あっても、最初の入力までたどれます。最終的な成果物に残したくないときは、`merge` の
出力を `convert` に通してください。

### aggregate — 使う前に表の中身を調べる

```bash
tabpro aggregate [オプション] <入力ファイル>... --output <レポート.json>
```

列ごとに、値の種類の数、現れた型、最小と最大の長さ、値ごとの件数を報告します。
提出されたファイルをまとめて受け取ったとき、想定と違う値の入った列を最初に見つける
のに向いています。

| オプション | 説明 |
|---|---|
| `--output-file`, `--output`, `-O` | レポートのファイル（`.json`）。省略すると端末に表示する |
| `--keys-to-show-duplicates` | 指定した列で重複している値を、すべて並べる |
| `--keys-to-show-all-count` | 指定した列の値の件数を、上位だけでなくすべて並べる |
| `--keys-to-expand`, `--expand` | 配列の要素も、番号ごとに集計する |
| `--show-count-threshold`, `-C` | 値の種類がこの数を超えたら、要約だけを表示する（既定は 50） |
| `--show-count-max-length`, `-L` | 表示する値をこの長さで切る（既定は 100） |
| `--compare-columns`, `--compare` | 入力ファイルの列の構成を互いに比べる |
| `--no-warnings`, `--no-warn` | 警告を出さない（どの列にも当たらなかった `--keys-to-*`） |

`--compare-columns` で調べるのは、データの中身ではなく、ファイルどうしで列が
そろっているかです。50 人から表を回収すると、列の名前を変えた人、列を消した人、
自分で列を足した人が混ざります。

```bash
tabpro aggregate submissions/*.xlsx --compare-columns --output report.json
```

```
columns per file
┃ file      ┃ id ┃ label ┃ comment ┃ Comment ┃ memo ┃
│ alice.csv │ o  │   o   │    o    │    -    │  -   │
│ bob.csv   │ o  │   o   │    -    │    o    │  -   │
│ carol.csv │ o  │   o   │    o    │    -    │  o   │

files that differ from the expected columns
┃ file      ┃ missing ┃ extra   ┃
│ bob.csv   │ comment │ Comment │
│ carol.csv │         │ memo    │

column names that differ only in case, width or spacing
┃ variants          ┃
│ comment / Comment │
```

半分以上のファイルにある列を「あるはずの列」とみなし、足りない列と余分な列を
ファイルごとに示します。最後の表は、見た目だけが違う列を見つけるためのものです
（`comment` と `Comment`、`id` と全角の `ＩＤ` など）。名前は、NFKC 正規化をして、
大文字と小文字の違いと前後の空白を無視して比べます。それより緩い推測はしないので、
本当に別の名前を同じとみなすことはありません。

ファイルや列が多すぎて端末では要約になる場合も、JSON のレポートには、すべての
ファイルと列の対応を書き出します。

### validate — スキーマに合うかを検査する

```bash
tabpro validate [オプション] <入力ファイル>... --schema <schema.yaml>
```

`convert` は変換し、`validate` は判定だけをします。変換では既定値を補って先へ進んで
よい場面がありますが、検査では、仕様に合わないことを報告しなければなりません。
そのため、コマンドを分けています。

| オプション | 説明 |
|---|---|
| `--schema`, `-S` | スキーマのファイル（YAML）。必須 |
| `--output-valid`, `--valid` | スキーマに合う行 |
| `--output-invalid`, `--invalid` | スキーマに合わない行。理由を付けて書き出す |
| `--report` | 違反の一覧（1件1行） |
| `--no-warnings`, `--no-warn` | 警告を出さない（スキーマの未知のキーと、重複したキー） |

```yaml
# schema.yaml
columns:
  id:
    required: true        # 列があり、空でないこと
    type: int             # bool / float / int / str
    pattern: '^[0-9]{4}$'
    unique: true          # すべての入力ファイルを通して、重複しないこと
  local_no:
    required: true
    unique: per_file      # ファイルの中でだけ重複しないこと
  label:
    required: true
    enum: [positive, negative, neutral]
  comment:
    required: false       # 値があるときだけ検査する
    max_length: 200

# スキーマに書いていない列の扱い。error / warn / ignore。既定は warn
unknown_columns: warn
```

`unique` は、最初の1件ではなく2件目以降を違反として報告するので、差し戻す行が
はっきりします。既定ではすべての入力ファイルを通して調べるため、別の人の表で同じ
id が使われていても見つかります。ファイルの中でだけ重複しなければよい番号には
`per_file` を使ってください。

`unknown_columns: warn` は、スキーマに無い列を数えて最後に表示しますが、失敗には
しません。誰かが列を足したことに気付くためのものです。`error` にすると違反として
扱います。

> YAML が別の値として読む列名は、引用符で囲んでください。`no`・`No`・`on`・`off` は
> 真偽値になり、`no` と `No` は同じキーにまとまって、2つの定義が黙って1つになります。
> `'no':` と書けば文字列のままです。この問題のあるスキーマは、誤って読まずに
> エラーにします。

```bash
tabpro validate submissions/*.xlsx --schema schema.yaml \
  --output-valid   delivery.jsonl \
  --output-invalid rejected.jsonl \
  --report         violations.xlsx
```

```
validation summary
┃ rows ┃ valid ┃ invalid ┃
│    6 │     2 │       4 │

violations by column and rule
┃ column ┃ rule     ┃ count ┃
│ id     │ pattern  │     2 │
│ id     │ type     │     1 │
│ label  │ enum     │     1 │
│ label  │ required │     1 │
```

`--output-invalid` に書き出す行には `__violations__` が付き、行と理由が一緒に残ります。

```json
{"id": "abc", "label": "positive",
 "__violations__": [
   {"column": "id", "rule": "type", "expected": "int", "actual": "abc"},
   {"column": "id", "rule": "pattern", "expected": "^[0-9]{4}$", "actual": "abc"}]}
```

`__violations__` は、ステージング領域には入れていません。ステージング領域は出力の前に
捨てる作業用の値を置く場所で、違反の理由は捨ててはならないためです。

`--report` には、書き出せる形式ならどの拡張子も使えます。`violations.xlsx` とすれば、
違反1件が1行で、ファイル名と行の番号の付いた表になり、記入した人へそのまま返せます。
行の番号は見出しを除いて 0 から数えるので、空行が無ければ、Excel の画面の行番号より
2 小さくなります。

違反が無い場合も、CSV・TSV・Excel の `--report` には見出しを書きます。スキーマに合う行が
無い場合の `--output-valid` も同じです。`--output-invalid` は、すべての行がスキーマに
合えば空になります。

終了コードは、スクリプトから使えるように決めています。

| 終了コード | 意味 |
|---|---|
| 0 | すべての行がスキーマに合う |
| 1 | 違反が見つかり、分けて書き出した |
| 2 | 検査できなかった（スキーマの誤り、ファイルが無いなど） |

```bash
tabpro validate incoming.xlsx --schema schema.yaml --invalid bad.jsonl \
  || echo '差し戻し'
```

必須の列が空のときは、空であることだけを報告し、整数でないという違反は重ねて
出しません。必須でない列は、値があるときだけ検査します。

`unique` の検査では、それまでに現れた値だけを覚え、行は保持しません。

### sort — 並べ替え

```bash
tabpro sort [オプション] <入力ファイル>... --sort-keys <キー>... --output <出力ファイル>
```

| オプション | 説明 |
|---|---|
| `--sort-keys`, `--sort-key`, `-K` | 並べ替えに使う列 |
| `--output-file`, `--output`, `-O` | 出力ファイル |
| `--reverse`, `-R` | 降順にする |
| `--numeric`, `-N` | 数として読める値を、数の大きさで並べる |

値は読んだままの型で比べるので、CSV の数の列は、既定では文字列として並びます
（`10` が `5` より前）。`--numeric` を付けると、数として読める値を数の大きさで並べ、
読めない値はその後に文字列の順で並べます。型が混ざっていても止まらず、文字列として
比べます。

### compare — 2つのファイルの比較

```bash
tabpro compare [オプション] <ファイル1> <ファイル2> --query <キー>... --output <差分ファイル>
```

片方にしか無い行と、両方にある行の項目ごとの違いを報告します。消えた値には `-`、
足された値には `+` が付きます。

| オプション | 説明 |
|---|---|
| `--query-keys`, `--query`, `-Q` | 行を特定する列（必須） |
| `--compare-keys`, `--compare`, `-C` | 比べる列（既定はすべて）。どちらのファイルにも無い列は警告する |
| `--output-path`, `--output`, `-O` | 出力ファイル |

## アクション

アクションは `convert` の `--do` に、1つを1つの文字列で渡します。

```
<アクション名>:<項目>[:<オプション>]
```

`<項目>` は `結果=元` の組をカンマで区切ったものです。名前だけを書くと、結果と元が
同じ名前になります。`<オプション>` は、`キー=値` か名前だけのフラグをカンマで区切った
ものです。アクションに無い名前は、警告を出して無視します。結果はステージング領域に
入るので、出力に入れるものは `--pick` で指定してください。

アクションは書いた順に実行します。`--do` は繰り返しても、1つに複数の値を渡しても
よく、どちらも積み重なります。次の2つは同じ意味です。

```bash
tabpro convert in.csv --do 'cast:score=score:as=int' 'filter:score!=0' ...
tabpro convert in.csv --do 'cast:score=score:as=int' --do 'filter:score!=0' ...
```

`--pick` など、複数の値を取るほかのオプションも同じです。

| アクション | 書き方 | オプション | 説明 |
|---|---|---|---|
| `assign` | `assign:t=s` | `default`, `required`, `ignore-empty` | 値を写す。`required` を付けると、値が無いか空のときにエラーにする。`0` と `false` は値として扱う |
| `assign-constant` | `assign-constant:t=値` | `type`（`str`/`int`/`float`/`bool`） | 決まった値を入れる |
| `assign-format` | `assign-format:t={a}-{b}` | — | ほかの項目から文字列を組み立てる |
| `assign-id` | `assign-id:t=s` | `context`, `reverse` | 値の種類ごとに連番を振る |
| `assign-length` | `assign-length:t=s` | — | 値の長さ |
| `cast` | `cast:t=s` | `as`（`bool`/`int`/`float`/`str`）, `required`, `default` | 型を変える。`bool` が受け付けるのは `true`/`yes`/`on`/`1` と `false`/`no`/`off`/`0` だけ。`default` も `as` の型に変える |
| `filter` | `filter:項目==値` | — | 条件に合う行を残す（`==`、`!=`、`=~`、数の比較の `>`・`>=`・`<`・`<=`） |
| `filter-empty` | `filter-empty:項目` | — | 項目が無いか、空（null・空文字・空の配列）の行を残す |
| `filter-not-empty` | `filter-not-empty:項目` | — | 項目に値のある行を残す。`0` と `false` は値として扱う |
| `join` | `join:t=s` | `delimiter`（既定は `;`） | 配列をつなげて文字列にする |
| `omit` | `omit:項目` | `purge` | 列を外す。`purge` を付けると、ステージング領域にも残さない |
| `parse` | `parse:t=s` | `as`（`bool`/`json`/`literal`）, `required`, `default` | 文字列を解釈して値にする |
| `parse-json` | `parse-json:t=s` | `required` | `as=json` の `parse` の省略形 |
| `push` | `push:t=s` | `condition` | 配列に値を足す |
| `replace` | `replace:t=s` | `old`, `new`, `count`, `recursive` | 文字列の一部を置き換える |
| `split` | `split:t=s` | `delimiter` | 文字列を分けて配列にする |

`join` と `assign-format` は、null を空文字として書きます。`assign-format` で
`{a!s}` と書くと `None` になります。

フィルターで外れた行は、`--output-file-filtered-out` が無ければ捨てます。

フィルターの項目が行に無いときは、「条件に合わない」とみなします。`==` では外れ、
`!=` では残るので、`filter:x!=0` は `x` の無い行を残します。例外は `None` との比較で、
無い値を `None` という文字列にしてから比べるため、`filter:x!=None` では `x` の無い行も
外れます。現時点の仕様で、今後見直す可能性があります。

数の比較（`>`・`>=`・`<`・`<=`）は、列はあるのに値が空の行や、数として読めない行が
あると、エラーで止まります。空の行を含む表では、先に `filter-not-empty` で外してください。

```bash
# id が4桁の数でない行を、捨てずに分ける
tabpro convert submissions.xlsx \
  --do 'filter:id=~^[0-9]{4}$' \
  --output valid.jsonl \
  --output-filtered-out rejected.jsonl
```

## 設定ファイル

繰り返し使う指定は YAML に書き、`--config` で渡せます。コマンドラインの `--do` と
`--pick` は、設定ファイルの内容に加えて適用します。

```yaml
# 出力する列（この順に並ぶ）
# 名前を変えないならリストで書く
pick:
  - id
  - name

# 名前を変えるなら、新しい名前をキーにして書く
# （1つの pick の中で、リストとこの書き方は混ぜられない）
#
# pick:
#   id: id
#   score: raw_score

process:
  # 決まった値
  assign_constants:
    source_batch: 2026-04

  # ほかの項目から組み立てる文字列
  assign_formats:
    label: '{name} ({id})'

  # 項目の長さ
  assign_length:
    name_length: name

  # 値の種類ごとの連番
  # リストで書くと複数の列をキーにする。context を書くと、その組ごとに番号を振り直す
  assign_ids:
    speaker_id: speaker_name
    utterance_id:
      primary: [speaker_name, utterance]
      context: [document_id]

  # 複数の項目を配列にまとめる
  # 名前だけの要素は省略可（無ければ null が入る）。
  # field: で書いた要素は、optional: true を付けないと必須になる
  assign_array:
    choices:
      - choice_a
      - field: choice_b
        optional: true

  # 条件に合う行だけを残す
  # operator: == != > >= < <= =~ not-in empty not-empty
  # （empty と not-empty では value を省略できる）
  filter:
    - field: status
      operator: '=='
      value: done

  # 配列に足す。condition を書くと、その項目が真のときだけ足す
  # 元の項目が無いときは null を足す（意図した動作）。
  # 配列でない項目に足そうとすると AttributeError になる
  push:
    - target: notes
      source: comment
      condition: has_comment

  # 文字列を分けて配列にする
  split:
    tags:
      field: raw_tags
      delimiter: ';'
```

## 分かっている制限

- **メモリ**: `convert` と `validate` は1行ずつ読んで処理するので、入力が大きくても
  使用量は増えません。これは CSV・TSV・JSON Lines・`.dbq` の場合で、JSON と Excel は、
  読むときはファイル全体を読み込み、書くときはすべての行を溜めてから書き出します。
  `validate` は、見つけた違反の一覧も保持します。`aggregate` は、数えている値の種類を保持します。`sort`・
  `compare`・`merge` は、処理の性質上すべての行を保持します。20 万行・30 MB の
  JSON Lines で測った値は次のとおりです。

  | コマンド | 最大の使用量 |
  |---|---|
  | `convert`, `validate` | 約 85 MB |
  | `aggregate` | 約 185 MB |
  | `sort` | 約 380 MB |
  | `merge` | 約 690 MB |
- **標準出力はほとんど使いません**: `--output` を省略したときにレポートを標準出力へ
  出すのは `aggregate` だけです。ほかのコマンドは `--output` のファイルに書くので、
  シェルのパイプの途中には置けません。`--verbose` の分も含めてログは標準エラーに
  出すので、`tabpro aggregate -v in.csv > report.json` のファイルにはレポートだけが
  入ります。
- **アクションのオプションの値にカンマは使えません**: オプションの区切りがカンマの
  ためです。`split:t=s:delimiter=,` は動きません。
- **`sort` は読んだままの型で比べます**: CSV の列は文字列として並びます。
- **オブジェクトの入れ子は 100 段までです**: それより深いと、場所を示してエラーに
  します。
- **配列は CSV・TSV・Excel を通すと元に戻りません**: `['a', 'b']` のような文字列として
  書き出され、読み直しても1つの文字列のままです。書き出す前に `join` で文字列に
  するか、JSON・JSON Lines を使ってください。
- **Excel の日付だけのセルには時刻が付きます**: `2020-01-02` のセルは
  `2020-01-02 00:00:00` という文字列になります。本当に0時の日時と区別できないので、
  変換せずに読んだままの値を渡します。
- **文字コードの自動判定は、UTF-8（BOM 付きも可）・BOM 付きの UTF-16・
  Shift-JIS（`cp932`）・EUC-JP だけです**: どれでも読めないファイルはエラーになり、
  `--encoding` の指定を求めます。BOM の無い UTF-16 は見分けられないので、
  `--encoding` を指定してください。
  指定した文字コードで読めないときも、ほかの文字コードは試さずにエラーにします。
- **Excel のセルに入らない値があります**: 15 桁を超える整数は、数値にすると末尾の桁が
  変わるため、文字列として書き出します。32,767 文字を超える文字列は、警告を出して
  切り詰めます。`=` で始まる値は、数式ではなく文字列として書き出します。
- **見出しに同じ列名が2つあると、後の列が優先されます**: 前の列の値は、警告なしに
  使えなくなります。CSV・TSV なら、`--no-header` を付けて列を番号（`0`・`1`・…）で
  指定してください。
- **出力先は、入力やほかの出力と同じファイルにできません**: `convert`・`validate`・
  `merge` では、上書きで中身を失わないようにエラーにします。`sort`・`aggregate`・
  `compare` は、すべて読み終えてから書くので、入力と同じファイルを出力にできます。

## ライセンス

MIT。[LICENSE](LICENSE) を参照してください。
