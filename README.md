# TabPro — Table Data Processor

TabPro is a command-line toolkit for reshaping tabular data, built for a
specific situation: **data that people produced by hand.** Spreadsheets come
back with columns renamed or added on a whim, rows that do not follow the
spec, and values typed in the wrong format. TabPro is designed to detect
those anomalies, separate them from the rest, transform what is left, and
deliver it as JSON or JSON Lines.

If your input is already clean and machine-generated, tools like
[Miller](https://github.com/johnkerl/miller), [csvkit](https://csvkit.readthedocs.io/)
or [DuckDB](https://duckdb.org/) will serve you better and faster. TabPro
does not try to compete with them on throughput or on breadth of features.

日本語版の README は [README.ja.md](https://github.com/akivajp/tabpro/blob/main/README.ja.md) にあります。

## Installation

```bash
pip install tabpro
```

Requires Python 3.11 or later.

## Supported formats

| Format | Extension | Read | Write |
|---|---|:-:|:-:|
| CSV | `.csv` | ✓ | ✓ |
| TSV | `.tsv` | ✓ | ✓ |
| Excel | `.xlsx` | ✓ | ✓ |
| Excel (legacy) | `.xls` | ✓ | |
| JSON | `.json` | ✓ | ✓ |
| JSON Lines | `.jsonl` | ✓ | ✓ |
| SQL query | `.dbq` | ✓ | |

The format is chosen from the file extension, so conversion is just a matter
of naming the output file:

```bash
tabpro convert annotations.xlsx --output delivery.jsonl
```

Blank lines in CSV, TSV and JSON Lines files are skipped, with a warning that
gives their line numbers. They are not counted as rows.

Excel cells are read as text so that dates and long numbers are not silently
reinterpreted. `.xls` can be read but not written, because no maintained
library still writes the legacy format; write `.xlsx` instead.

A workbook with several sheets reads only the first visible one. It says so
rather than dropping the rest in silence:

```
warning: book.xlsx has 3 sheets; reading only 'first' and skipping
['second', 'third']. Use --sheet to choose one, or --all-sheets to read them all.
```

`--sheet NAME` picks one, and `--all-sheets` reads every visible sheet in
order, recording which sheet each row came from in the staging area. Every
command accepts both. In `merge` and `compare` they apply to all the Excel
inputs; if the sheet names differ, extract one of them with `convert` first.

Nested JSON values are flattened to dot-separated columns when written to CSV/TSV/Excel (`user.name`), and rebuilt into nested objects when
written back to JSON/JSON Lines. A dot at the start or the end of a column name,
or next to another dot, does not nest: `No.` and `.NET` stay as they are.

Rows need not all have the same columns, whether they come from JSON or from
several input files. In a CSV or TSV output, columns missing from the first row
are added to the end of the header, with a warning, and rows without them get an
empty value. With `--pick`, the columns keep the order given there.

## Reading from a database

A `.dbq` file describes a query, and is then accepted anywhere an input file
is — which is mostly useful for checking annotations against a master table
without exporting it first:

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

The connection lives in a file rather than on the command line on purpose: a
URL typed as an argument ends up in shell history and in `ps` output, password
and all. `${VAR}` in either field is replaced from the environment, so
credentials need not be written down at all, and a variable that is not set is
an error rather than a literal `${DB_PASSWORD}` sent to the server. Any URL
that gets logged has its credentials masked.

**Only read-only queries are accepted.** A query must begin with `SELECT` or
`WITH` and be a single statement, so a mistake in a `.dbq` file cannot delete
anything. SQLite connections are additionally opened in read-only mode.

SQLite needs nothing beyond the standard library. Other databases go through
SQLAlchemy, which is an optional install:

```bash
pip install "tabpro[sql]"
```

```yaml
url: postgresql+psycopg://${DB_USER}:${DB_PASSWORD}@db.internal/records
query: SELECT id, name FROM customers
```

Rows are streamed from the cursor in batches rather than fetched all at once.

## The staging area

This is the one concept worth reading before anything else, because it
explains why an action may appear to do nothing.

Every row carries a hidden namespace called `__staging__`. **Actions write
their results into staging rather than into the row itself, and staging is
discarded just before the row is written out.**

So this command produces output identical to its input:

```bash
# The cast happens, but its result is discarded with the staging area.
tabpro convert input.csv --do 'cast:score=score:as=int' --output out.jsonl
```

You promote staged values into the output with `--pick`, which also declares
the output schema and its column order:

```bash
tabpro convert input.csv \
  --do 'cast:score=score:as=int' \
  --pick id score \
  --output out.jsonl
```

```json
{"id": "1", "score": 10}
```

The point is that intermediate values never pollute what you deliver. You
can build up as many working values as a transformation needs and then state
exactly which of them are part of the result.

`--pick` can also rename columns, with the new name on the left:

```bash
tabpro convert input.csv --pick 'user_id=id' 'display_name=name' --output out.jsonl
```

When an action looks up a field, it searches three places in order:

1. `__staging__.<name>` — a value produced by an earlier action
2. `<name>` — a column of the row itself
3. `__staging__.__input__.<name>` — the original input value, before any action

That ordering is what lets actions be chained: each one sees what the
previous one produced.

To see the staging area instead of discarding it, pass `--output-debug`.

### Tracing a row back to where it came from

`convert` and `merge` record, in the staging area, the file and row index a row
came from (the index leaves out the header and starts at 0). `validate` and `sort`
do not add a record, but keep the one the input already carries. Crucially,
**a row that already carries that information keeps it**: it is not overwritten with the name of whatever intermediate file it passed
through. So a pipeline can carry the origin all the way to the end and drop it
only at the last step.

```bash
tabpro merge --previous base.xlsx --new corrections.xlsx --keys id \
  --use-staging --output-base merged.jsonl        # origin recorded

tabpro convert merged.jsonl --output-debug \
  --do 'cast:score=score:as=int' --output checked.jsonl   # origin survives

tabpro convert checked.jsonl --output delivery.jsonl      # origin dropped
```

`merge` records the base row's origin by default, and with `--use-staging`
a corrected row instead points at the correction it came from. `validate`
carries the origin through too: if its input has the record, a rejected row
states both where it came from and what was wrong with it. Otherwise, use
`--report`, which gives the file and row index of every violation.

## Commands

Every command is available both as a subcommand and as a standalone
executable (`tabpro convert` = `tabpro-convert` = `convert-tables`).
All of them accept `--help`, `--verbose` / `-v` and `--version` / `-V`.

### convert — transform and change format

```bash
tabpro convert [options] <input_file>... --output <output_file>
```

| Option | Description |
|---|---|
| `--output-file`, `--output`, `-O` | Output file path |
| `--output-file-filtered-out`, `--output-filtered-out`, `-f` | Write rows removed by filters here, instead of dropping them |
| `--config`, `-c` | YAML configuration file |
| `--do-actions`, `--actions`, `--do` | Actions to apply (see below) |
| `--pick-columns`, `--pick` | Columns to emit, optionally renamed as `new=old` |
| `--action-delimiter` | Separator inside action strings (default `:`) |
| `--ignore-file-rows`, `--ignore` | Skip specific rows, given as `file:index`; the first data row is 0 |
| `--no-header` | Treat CSV/TSV input as having no header row; columns become `0`, `1`, … |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |
| `--output-debug` | Keep the staging area in the output |
| `--limit` | Load only the first N rows of each input file |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--no-warnings`, `--no-warn` | Suppress warnings (config file issues, unknown action options, `--ignore` entries that matched no row, `--pick` columns that matched no row) |


Multiple input files are concatenated. `--output-file-filtered-out` is the
one to reach for when triaging bad data: the rows a filter rejects are
written to a separate file for inspection rather than quietly disappearing.

If no row is left, a CSV, TSV or Excel output still has its header: the columns
of `--pick`, or those of the input. The file for the filtered-out rows is empty
when nothing was filtered out.

### merge — apply hand-made corrections to a base table

```bash
tabpro merge --previous <base>... --new <corrections>... --keys <key>... [options]
```

Rows are matched on `--keys`. Every field present in a correction file
overwrites the corresponding field of the matching base row.

| Option | Description |
|---|---|
| `--previous-files`, `--previous`, `--old`, `-P` | Base files |
| `--modification-files`, `--new`, `-M` | Files holding the corrections |
| `--keys`, `-K` | Primary key columns |
| `--merge-fields` | Limit the merge to these fields (default: every field of the correction file). A field found in no correction row is reported with a warning |
| `--output-base-data-file`, `--output-base` | All base rows, with corrections applied |
| `--output-modified-data-file`, `--output-modified` | Only the rows that were corrected |
| `--output-remaining-data-file`, `--output-remaining` | Only the rows that were **not** corrected |
| `--ignore-not-found` | Skip correction rows whose key is absent from the base, instead of failing |
| `--allow-duplicate-conventional-keys` | Permit duplicate keys in the base files |
| `--allow-duplicate-modification-keys` | Permit duplicate keys in the correction files |
| `--merge-staging`, `--use-staging` | Carry the staging area across the merge |
| `--limit` | Load only the first N rows of each input file (applies to both sides) |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |

> **`--merge-staging` replaces the whole staging area.** The staging
> subtree of a correction row overwrites the base row's staging as a
> whole, so after the merge `__staging__.__file__` points to the
> correction file rather than the base file. This is the documented
> behavior for now; revisiting how origins are carried may change it.

NOTE: the output files carry the origin block `__staging__` (the source
file and row index of every row). This is deliberate: `convert` keeps
the origin its input already carries, so a merge in the middle of a
pipeline does not break the trace back to the first input file. Since
`convert` strips staging from its own output, staging is absent there
and present only in the files `merge` writes. If you do not want the
block in a final artifact, run `convert` on the merged file.

`--output-remaining-data-file` is what tells you which rows are still
waiting for someone to look at them. When there are none, a CSV, TSV or Excel
output still has its header.

### aggregate — profile a table before trusting it

```bash
tabpro aggregate [options] <input_file>... --output <report.json>
```

Reports, per column: how many distinct values there are, which types
appeared, the minimum and maximum length, and a value/count breakdown.
Useful as a first pass over a batch of submissions, to see which columns
hold something unexpected.

| Option | Description |
|---|---|
| `--output-file`, `--output`, `-O` | Report path (`.json`), printed to the terminal when omitted |
| `--keys-to-show-duplicates` | List every duplicated value for these columns |
| `--keys-to-show-all-count` | List all value counts for these columns, not just the top ones |
| `--keys-to-expand`, `--expand` | Also aggregate array elements individually, by index |
| `--show-count-threshold`, `-C` | Above this many distinct values, show only a summary (default 50) |
| `--show-count-max-length`, `-L` | Truncate displayed values to this length (default 100) |
| `--compare-columns`, `--compare` | Compare the column sets of the input files against each other |
| `--limit` | Load only the first N rows of each input file |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--no-warnings`, `--no-warn` | Suppress warnings (`--keys-to-*` columns that matched no input column) |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |


`--compare-columns` answers a different question: not what is in the data,
but whether the files agree on their shape. When fifty people each send back
a spreadsheet, some of them will have renamed a column, dropped one, or
added their own.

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

Columns present in at least half the files are taken as expected; the rest
are reported per file as missing or extra. The last table catches the common
case of a column that only looks different — `Comment` for `comment`, or a
full-width `ＩＤ` for `id`. Names are compared after NFKC normalization,
case folding and trimming, and nothing fuzzier than that, so a genuinely
different name is never guessed at.

The full file-by-column matrix is always written to the JSON report, even
when the terminal falls back to a summary because there are too many files
or columns to lay out.

### validate — check a table against a schema

```bash
tabpro validate [options] <input_file>... --schema <schema.yaml>
```

`convert` transforms, `validate` only judges. They are separate because a
transformation is allowed to fill in a default and carry on, while a check
has to report that the data did not meet the spec.

| Option | Description |
|---|---|
| `--schema`, `-S` | Schema file (YAML), required |
| `--output-valid`, `--valid` | Rows that satisfy the schema |
| `--output-invalid`, `--invalid` | Rows that do not, each annotated with why |
| `--report` | The list of violations, one row each |
| `--limit` | Load only the first N rows of each input file |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--no-warnings`, `--no-warn` | Suppress warnings (unknown or duplicate keys in the schema file) |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |


```yaml
# schema.yaml
columns:
  id:
    required: true        # the column must be present and not empty
    type: int             # bool / float / int / str
    pattern: '^[0-9]{4}$'
    unique: true          # no other row, in any input file, may repeat it
  local_no:
    required: true
    unique: per_file      # unique within each file, not across them
  label:
    required: true
    enum: [positive, negative, neutral]
  comment:
    required: false       # checked only when a value is present
    max_length: 200

# What to do about columns the schema does not mention.
# error / warn / ignore. The default is warn.
unknown_columns: warn
```

`unique` reports the second and later occurrences, not the first, so what
has to be sent back is unambiguous. It spans every input file by default,
which is what catches an id reused between two people's spreadsheets; use
`per_file` for a number that only has to be unique within one file.

`unknown_columns: warn` counts columns the schema does not mention and shows
them at the end without failing the run — enough to notice that someone
added a column of their own. `error` turns them into violations.

> Quote column names that YAML would read as something else. `no`, `No`,
> `on` and `off` become booleans, and `no` and `No` collapse into the same
> key, silently merging two definitions. Writing `'no':` keeps it as text.
> A schema that hits this is rejected rather than quietly misread.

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

Rows written to `--output-invalid` carry a `__violations__` field saying
what failed, so the row and its reasons travel together:

```json
{"id": "abc", "label": "positive",
 "__violations__": [
   {"column": "id", "rule": "type", "expected": "int", "actual": "abc"},
   {"column": "id", "rule": "pattern", "expected": "^[0-9]{4}$", "actual": "abc"}]}
```

`__violations__` is deliberately not part of the staging area: staging holds
working values that are thrown away before output, and these are the one
thing that must survive it.

`--report` takes any supported extension, so `violations.xlsx` gives you a
spreadsheet — one row per violation, with the file and row index — that can
go straight back to whoever filled the form in. The index starts at 0 for the
first data row, so without blank rows it is 2 less than the row number Excel
shows.

When there is no violation, a CSV, TSV or Excel report still has its header, and
so does the file for the valid rows when there are none. The file for the
invalid rows is empty when every row is valid.

The exit status is meant to be used from a script:

| Status | Meaning |
|---|---|
| 0 | every row satisfies the schema |
| 1 | violations were found, and separated out |
| 2 | the check could not run (bad schema, missing file, …) |

```bash
tabpro validate incoming.xlsx --schema schema.yaml --invalid bad.jsonl \
  || echo 'send it back'
```

A required column that is empty reports only that, rather than also
complaining that the empty value is not an integer. Optional columns are
checked only when they hold a value.

Checking `unique` means remembering the values seen so far; only those
values are held, never the rows.

### sort

```bash
tabpro sort [options] <input_file>... --sort-keys <key>... --output <output_file>
```

| Option | Description |
|---|---|
| `--sort-keys`, `--sort-key`, `-K` | Columns to sort by |
| `--output-file`, `--output`, `-O` | Output file path |
| `--reverse`, `-R` | Descending order |
| `--numeric`, `-N` | Sort numeric values in numeric order |
| `--limit` | Load only the first N rows of each input file |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |


Values are compared as they are read, so numeric columns coming from CSV
sort as strings by default (`10` before `5`). Pass `--numeric` to compare
values that look numeric in numeric order; values that do not, sort after
them in string order. Keys whose types are mixed (for example integers
from JSON mixed with strings) never abort the sort; they fall back to
string comparison.

### compare

```bash
tabpro compare [options] <file1> <file2> --query <key>... --output <diff_file>
```

Reports rows present in only one of the files, and per-field differences for
rows present in both. Removed values are prefixed with `-`, added ones
with `+`.

| Option | Description |
|---|---|
| `--query-keys`, `--query`, `-Q` | Columns identifying a row (required) |
| `--compare-keys`, `--compare`, `-C` | Columns to compare (default: all). A column found in neither file is reported with a warning |
| `--output-path`, `--output`, `-O` | Output file path |
| `--limit` | Load only the first N rows of each input file (applies to both files) |
| `--encoding` | Text encoding of CSV/TSV/JSON/JSONL input (default: auto-detected among UTF-8 (BOM tolerated), UTF-16 with a BOM, Shift-JIS and EUC-JP; an explicit value is used strictly) |
| `--sheet` | Excel sheet to read (default: the first visible one) |
| `--all-sheets` | Read every visible sheet of an Excel workbook |

## Actions

Actions are given to `convert` via `--do`, one string per action:

```
<action-name>:<fields>[:<options>]
```

`<fields>` is a comma-separated list of `target=source` pairs — a bare name
means target and source are the same. `<options>` is a comma-separated list
of `key=value` pairs or bare flags; a name the action does not have is ignored
with a warning. Remember that results land in staging,
so `--pick` decides what actually reaches the output.

Actions run in the order given. `--do` can be repeated or take several
values at once; both accumulate, so these two are equivalent:

```bash
tabpro convert in.csv --do 'cast:score=score:as=int' 'filter:score!=0' ...
tabpro convert in.csv --do 'cast:score=score:as=int' --do 'filter:score!=0' ...
```

The same holds for `--pick` and the other options that take several values.

| Action | Form | Options | Description |
|---|---|---|---|
| `assign` | `assign:t=s` | `default`, `required`, `ignore-empty` | Copy a value. `required` fails if it is absent or empty; `0` and `false` are values |
| `assign-constant` | `assign-constant:t=value` | `type` (`str`/`int`/`float`/`bool`) | Set a fixed value |
| `assign-format` | `assign-format:t={a}-{b}` | — | Build a string from other fields |
| `assign-id` | `assign-id:t=s` | `context`, `reverse` | Assign sequential integer ids per distinct value |
| `assign-length` | `assign-length:t=s` | — | Length of the value |
| `cast` | `cast:t=s` | `as` (`bool`/`int`/`float`/`str`; `bool` accepts `true`/`yes`/`on`/`1` and `false`/`no`/`off`/`0`, and rejects anything else), `required`, `default` (cast per `as`) | Convert the type |
| `filter` | `filter:field==value` | — | Keep matching rows (`==`, `!=`, `=~`, and the numeric `>`, `>=`, `<`, `<=`) |
| `filter-empty` | `filter-empty:field` | — | Keep rows where the field is absent or empty (null, an empty string or an empty array) |
| `filter-not-empty` | `filter-not-empty:field` | — | Keep rows where the field has a value; `0` and `false` are values |
| `join` | `join:t=s` | `delimiter` (default `;`) | Join an array into a string |
| `omit` | `omit:field` | `purge` | Remove a column; `purge` discards it instead of staging it |
| `parse` | `parse:t=s` | `as` (`bool`/`json`/`literal`), `required`, `default` | Parse a string into a value |
| `parse-json` | `parse-json:t=s` | `required` | Shorthand for `parse` with `as=json` |
| `push` | `push:t=s` | `condition` | Append a value to an array |
| `replace` | `replace:t=s` | `old`, `new`, `count`, `recursive` | Replace a substring |
| `split` | `split:t=s` | `delimiter` | Split a string into an array |

Rows rejected by a filter are dropped unless `--output-file-filtered-out`
is given.

`join` and `assign-format` write a null as an empty string. In `assign-format`,
`{a!s}` writes it as `None`.

NOTE: when a filter field is missing from a row, `==`, `!=`, `=~` and the
numeric comparisons see an empty value. The comparisons treat this as
"not matching": a missing field fails `==` and passes `!=`, so
`filter:x!=0` keeps rows without an `x`. One accidental exception: a
missing field does not match the literal value `None` (the missing value
is stringified as `None` before the comparison), so `filter:x!=None`
drops rows without an `x` as well. This asymmetry is the documented
behavior for now; revisiting how missing fields are treated in
comparisons may change it.

The numeric comparisons (`>`, `>=`, `<`, `<=`) stop with an error at a row that
has the column but no value in it, or a value that is not a number. If some rows
are empty, put `filter-not-empty` first.

```bash
# Separate rows whose id does not look like a 4-digit number,
# rather than losing them.
tabpro convert submissions.xlsx \
  --do 'filter:id=~^[0-9]{4}$' \
  --output valid.jsonl \
  --output-filtered-out rejected.jsonl
```

## Configuration file

Anything repeated often belongs in a YAML file passed with `--config`.
Command-line `--do` and `--pick` are applied in addition to it.

```yaml
# Columns to emit, in this order.
# Use a list to keep the names as they are...
pick:
  - id
  - name

# ...or a mapping to rename them, with the new name as the key.
# (a list and a mapping cannot be mixed in one `pick` block)
#
# pick:
#   id: id
#   score: raw_score

process:
  # Fixed values
  assign_constants:
    source_batch: 2026-04

  # Strings built from other fields
  assign_formats:
    label: '{name} ({id})'

  # Length of a field
  assign_length:
    name_length: name

  # Sequential ids per distinct value.
  # A list uses several columns as the key; `context` numbers
  # independently within each group.
  assign_ids:
    speaker_id: speaker_name
    utterance_id:
      primary: [speaker_name, utterance]
      context: [document_id]

  # Collect several fields into an array
  # NOTE: `optional` defaults differ by item form: a plain string item is
  # optional (a missing field becomes a null element), while a `field:`-style
  # dict item is required unless `optional: true` is set explicitly.
  assign_array:
    choices:
      - choice_a
      - field: choice_b
        optional: true

  # Keep only matching rows.
  # operator: == != > >= < <= =~ not-in empty not-empty
  # (`empty` and `not-empty` need no value)
  filter:
    - field: status
      operator: '=='
      value: done

  # Append to an array, optionally only when another field is truthy
  # NOTE:
  #   If the source field is missing, `null` is appended to the array
  #   on purpose (a placeholder for a variable-length entry that Excel
  #   cannot represent). Pushing onto a non-list target raises
  #   AttributeError. Both may be tightened in the future.
  push:
    - target: notes
      source: comment
      condition: has_comment

  # Split a string into an array
  split:
    tags:
      field: raw_tags
      delimiter: ';'
```

## Known limitations

- **Memory.** `convert` and `validate` stream: they read a row, handle it and
  let it go, so memory stays flat whatever the input size. That holds for CSV,
  TSV, JSON Lines and `.dbq`: a JSON or Excel file is read as a whole, and
  written only after every row is collected. `validate` also keeps the list of
  violations it has found. `aggregate` holds the distinct values it is counting. `sort`, `compare` and `merge` have to
  hold every row by their nature — sorting and matching are not decidable one
  row at a time. Measured on a 30 MB JSON Lines file of 200,000 rows:

  | Command | Peak memory |
  |---|---|
  | `convert`, `validate` | ~85 MB |
  | `aggregate` | ~185 MB |
  | `sort` | ~380 MB |
  | `merge` | ~690 MB |
- **Almost no stdout.** Only `aggregate` writes its report to standard
  output when `--output` is omitted. The other commands write to the file
  named by `--output` and cannot be used in the middle of a shell pipeline.
  Logs, including those of `--verbose`, go to standard error, so
  `tabpro aggregate -v in.csv > report.json` writes only the report to the file.
- **Action options cannot contain a comma**, because options are themselves
  comma-separated. `split:t=s:delimiter=,` does not work.
- **`sort` compares values as they are read**, so CSV columns sort as text.
- **Objects can be nested up to 100 levels deep.** A deeper one stops with an
  error that gives its location.
- **Array values do not survive a trip through CSV/TSV/Excel.** They are
  written as their text representation (`['a', 'b']`) and read back as that
  one string, not as an array again. Use the `join` action to flatten an
  array into a string before exporting, or keep arrays in JSON/JSON Lines.
- **Excel date-only cells come back with a time of day.** A cell holding
  `2020-01-02` as a date reads as the text `2020-01-02 00:00:00`, because
  the loader stringifies Excel's parsed datetime. A genuine midnight
  timestamp is therefore indistinguishable from a date-only cell; no
  conversion is attempted, so the value is delivered exactly as read.
- **Text encoding is auto-detected**, but only among UTF-8 (BOM tolerated),
  UTF-16 with a BOM, Shift-JIS (`cp932`) and EUC-JP. A file that decodes as none
  of them fails with an error that asks for an explicit `--encoding`. UTF-16
  without a BOM is not recognized and needs `--encoding`. When `--encoding` is
  given, it is used strictly: no fallback, a wrong value stays an error.
- **Excel cells cannot hold everything.** Integers of more than 15 digits are
  written as text, because an Excel number would change their last digits. Text
  longer than 32,767 characters is truncated, with a warning. A value that
  starts with `=` is written as text, not as a formula.
- **Duplicate column names in a CSV/TSV/Excel header resolve last-wins.**
  If the same name appears twice, the later column's values shadow the
  earlier ones and the earlier values are silently unavailable. To address
  columns positionally in such an input, use `--no-header` on CSV/TSV (the
  columns become `0`, `1`, …) and reference them by index.
- **Output paths must not coincide.** An output file that is the same path
  as one of the input files, or as another output file (e.g. `--output` and
  `--output-file-filtered-out` in `convert`, or `--output-valid` and
  `--output-invalid` in `validate`, or two of `merge`'s three output
  options), fails with a clear error instead of truncating the other file.
  Only `convert`, `validate` and `merge` are checked; `sort`, `aggregate`
  and `compare` write after reading everything, so reusing an input path as
  their single output is allowed.

## License

MIT. See [LICENSE](LICENSE).
