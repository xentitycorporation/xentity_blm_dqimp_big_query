"""
verify_snapshot.py — Step 5 of the monthly build: check a newly loaded snapshot against the files
BLM delivered, compare it with the previous one, and write the result as Markdown.

First, for every table, the rows loaded in BigQuery against the rows delivered:
  - MLRS: the lines of the extracted .load files in the month folder (Full + MC, all states);
  - NLSDB: the row counts stored in Case_<date>.parquet and CaseLands_<date>.parquet.
MISMATCH means a table does not hold what was delivered: the load is incomplete or doubled. It is
not a prompt to look; the snapshot must not be reported as loaded. If the extracted files or the
Parquet files are no longer in the month folder, that table is marked FLAG: not checked.

Then, for the 24 MLRS tables and the two NLSDB tables, against the prior snapshot:
  - row counts and the change (from BigQuery's table metadata, which scans no data);
  - tables that are missing or empty;
  - real cases in blm_case (Status and Bond record types excluded) and the latest
    created / modified dates, parsed from MLRS's MM/DD/YYYY text (a raw MAX() on that text
    sorts alphabetically and gives the wrong answer);
  - the latest Created / Modified in the two NLSDB tables.

FLAG marks a number a person should look at: a missing or empty table, a row count that moved
by FLAG_PCT percent or more, real cases going down, or latest dates older than the prior
snapshot's. A flag is a prompt to look, not a finding.

Usage (run with the dev conda env, usually through run_build.ps1 -Step verify):
  python verify_snapshot.py --date 20261115 --month-folder <month folder>   # prior = the latest loaded before it
  python verify_snapshot.py --date 20261115 --prior 20261101 --out <month folder>\\verify_20261115.md
The month folder defaults to the folder of --out. Without either, the delivered-rows check is skipped
(and flagged).

Exit codes: 0 = no flags, 1 = error, 6 = written, with flags, 7 = written, with a MISMATCH between
the rows loaded and the rows delivered (takes priority over 6).
"""

import argparse
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT = 'xentity-sandbox-huy'
DATASET = 'blm_seta_dqimp'
STATUS_AND_BOND = ("'0123d0000005ISFAA2'", "'0123d0000004QFQAA2'")   # RECORDTYPEIDs excluded from real cases
FLAG_PCT = 2.0
MLRS_TS = "SAFE.PARSE_TIMESTAMP('%m/%d/%Y %H:%M:%S', {col})"


def mlrs_tables():
    folder = os.path.join(os.path.dirname(SCRIPT_DIR), 'schemas', 'mlrs_export_schemas')
    names = sorted(os.path.basename(p)[:-len('_schema.json')] for p in glob.glob(os.path.join(folder, '*_schema.json')))
    if not names:
        print(f'ERROR: no *_schema.json files in {folder}')
        sys.exit(1)
    return names


def bq_query(sql):
    """Run standard SQL through the bq CLI (SQL passed on stdin from a file) and return rows."""
    bq = shutil.which('bq') or shutil.which('bq.cmd')
    if not bq:
        print('ERROR: bq not found on PATH (Google Cloud SDK).')
        sys.exit(1)
    fd, path = tempfile.mkstemp(suffix='.sql')
    with os.fdopen(fd, 'w', encoding='utf-8', newline='\n') as f:
        f.write(sql)
    try:
        r = subprocess.run(f'"{bq}" query --nouse_legacy_sql --format=json --max_rows=100000 --quiet < "{path}"',
                           shell=True, capture_output=True, text=True)
    finally:
        os.remove(path)
    if r.returncode != 0:
        print('ERROR: BigQuery query failed. If the message mentions reauthentication, run')
        print('  `gcloud auth login` in a terminal and try again.')
        print('  ' + (r.stderr or r.stdout).strip()[:800])
        sys.exit(1)
    out = r.stdout.strip()
    return json.loads(out[out.index('['):]) if '[' in out else []


LOAD_RX = re.compile(r'^(?:CR_FULL|MC)_(.+)_([A-Z]{2})\.load$', re.IGNORECASE)


def count_lines(path):
    """Rows in one .load file: newline count, plus a last row without a newline."""
    n, last = 0, b''
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 24), b''):
            n += chunk.count(b'\n')
            last = chunk[-1:]
    return n + (1 if last and last != b'\n' else 0)


def delivered_rows(month_folder, date):
    """Rows BLM delivered per table, from the extracted .load files and the Parquet files.
    Returns ({table: rows}, {table: reason not checked})."""
    rows, missing = {}, {}
    for kind in ('Full', 'MC'):
        dirs = [d for d in glob.glob(os.path.join(month_folder, f'*_MLRS_{kind}')) if os.path.isdir(d)]
        if len(dirs) != 1:
            missing[f'MLRS {kind}'] = (f'{len(dirs)} *_MLRS_{kind} folders in the month folder' if dirs
                                       else f'no extracted *_MLRS_{kind} folder in the month folder')
            continue
        files = glob.glob(os.path.join(dirs[0], '*', '*.load'))
        if not files:
            missing[f'MLRS {kind}'] = f'no .load files under {os.path.basename(dirs[0])}'
            continue
        print(f'Counting rows in {len(files)} {kind} .load files ...', flush=True)
        with ThreadPoolExecutor(max_workers=4) as pool:
            for path, n in zip(files, pool.map(count_lines, files)):
                m = LOAD_RX.match(os.path.basename(path))
                if m:
                    t = m.group(1).lower()
                    rows[t] = rows.get(t, 0) + n
    try:
        import pyarrow.parquet as pq
    except ImportError:
        pq = None
    for t, name in (('nlsdb_case', f'Case_{date}.parquet'), ('nlsdb_case_land', f'CaseLands_{date}.parquet')):
        p = os.path.join(month_folder, name)
        if pq is None:
            missing[t] = 'pyarrow is not installed in this env'
        elif not os.path.exists(p):
            missing[t] = f'{name} is not in the month folder'
        else:
            rows[t] = pq.ParquetFile(p).metadata.num_rows
    return rows, missing


def fmt(n):
    return '—' if n is None else f'{int(n):,}'


def pct(new, old):
    if new is None or old in (None, 0):
        return None
    return 100.0 * (new - old) / old


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--date', required=True, help='snapshot to check, YYYYMMDD')
    ap.add_argument('--prior', help='snapshot to compare with (default: the latest loaded before --date)')
    ap.add_argument('--out', help='Markdown file to write (also printed)')
    ap.add_argument('--month-folder', help='folder holding the extracted .load files and the Parquet files '
                                           '(default: the folder of --out)')
    args = ap.parse_args()
    month_folder = args.month_folder or (os.path.dirname(os.path.abspath(args.out)) if args.out else None)
    if not re.fullmatch(r'\d{8}', args.date) or (args.prior and not re.fullmatch(r'\d{8}', args.prior)):
        print('ERROR: dates must be YYYYMMDD')
        return 1

    meta = bq_query(f"SELECT table_id, row_count FROM `{PROJECT}.{DATASET}.__TABLES__` "
                    f"WHERE REGEXP_CONTAINS(table_id, r'_\\d{{8}}$')")
    counts = {m['table_id']: int(m['row_count']) for m in meta}
    loaded = sorted({t[-8:] for t in counts if t.startswith('blm_case_')})
    if args.date not in loaded:
        print(f'ERROR: blm_case_{args.date} is not in {DATASET}; was the snapshot loaded?')
        return 1
    prior = args.prior or next((d for d in reversed(loaded) if d < args.date), None)
    if not prior:
        print('ERROR: no earlier snapshot to compare with; pass --prior')
        return 1

    flags, mismatches = [], []
    tables = mlrs_tables() + ['nlsdb_case', 'nlsdb_case_land']
    lines = [f'# Snapshot check: {args.date} compared with {prior}', '',
             f'Dataset `{PROJECT}.{DATASET}`. Row counts come from BigQuery table metadata. '
             f'FLAG = worth a look (missing, empty, moved by {FLAG_PCT:g}% or more, or dates going backwards); '
             f'it is not a finding. MISMATCH = the table does not hold the rows that were delivered.', '',
             '## Loaded rows vs delivered files', '']

    # --- every table against what was delivered ---
    if month_folder and os.path.isdir(month_folder):
        delivered, not_checked = delivered_rows(month_folder, args.date)
        lines += [f'Delivered rows: lines of the extracted `.load` files (Full + MC, all states) and the Parquet '
                  f'row counts, in `{month_folder}`.', '',
                  '| Table | Delivered | Loaded | Difference | |', '|---|---:|---:|---:|---|']
        for t in tables:
            loaded_n = counts.get(f'{t}_{args.date}')
            if t.startswith('nlsdb_'):
                why = not_checked.get(t)
            else:
                why = '; '.join(v for k, v in not_checked.items() if k.startswith('MLRS')) or None
            if why:
                flags.append(f'{t}: delivered rows not checked ({why})')
                lines.append(f'| {t} | — | {fmt(loaded_n)} | — | FLAG: not checked ({why}) |')
                continue
            deliv_n = delivered.get(t, 0)   # an MLRS table with no rows in any state has no .load lines
            diff = (loaded_n or 0) - deliv_n
            status = '' if loaded_n is not None and diff == 0 else 'MISMATCH'
            if status:
                mismatches.append(f'{t}: loaded {fmt(loaded_n)}, delivered {deliv_n:,} ({diff:+,})')
            lines.append(f'| {t} | {deliv_n:,} | {fmt(loaded_n)} | {diff:+,} | {status} |')
    else:
        flags.append('delivered rows not checked (no month folder: pass --month-folder or --out)')
        lines.append('Not checked: no month folder was given (`--month-folder` or `--out`).')

    lines += ['', '## Row counts', '',
             f'| Table | {prior} | {args.date} | Change | % | |', '|---|---:|---:|---:|---:|---|']
    for t in tables:
        old, new = counts.get(f'{t}_{prior}'), counts.get(f'{t}_{args.date}')
        p = pct(new, old)
        flag = ''
        if new is None:
            flag = 'FLAG: missing'
        elif new == 0 and (old or 0) > 0:
            flag = 'FLAG: empty'
        elif p is not None and abs(p) >= FLAG_PCT:
            flag = 'FLAG'
        if flag:
            flags.append(f'{t}: {flag.replace("FLAG: ", "").replace("FLAG", f"{p:+.2f}%" if p is not None else "")}'.strip())
        change = '—' if new is None or old is None else f'{new - old:+,}'
        lines.append(f'| {t} | {fmt(old)} | {fmt(new)} | {change} | {"—" if p is None else f"{p:+.2f}"} | {flag} |')

    # --- blm_case: real cases and how recent the data is ---
    def case_stats(d):
        rows = bq_query(
            f"SELECT COUNT(*) AS all_rows, "
            f"COUNTIF(RECORDTYPEID NOT IN ({', '.join(STATUS_AND_BOND)})) AS real_cases, "
            f"CAST(MAX({MLRS_TS.format(col='CREATEDDATE')}) AS STRING) AS latest_created, "
            f"CAST(MAX({MLRS_TS.format(col='LASTMODIFIEDDATE')}) AS STRING) AS latest_modified "
            f"FROM `{PROJECT}.{DATASET}.blm_case_{d}`")
        return rows[0] if rows else {}

    def nlsdb_stats(t, d):
        if f'{t}_{d}' not in counts:
            return {}
        rows = bq_query(f"SELECT CAST(MAX(Created) AS STRING) AS latest_created, "
                        f"CAST(MAX(Modified) AS STRING) AS latest_modified FROM `{PROJECT}.{DATASET}.{t}_{d}`")
        return rows[0] if rows else {}

    cp, cn = case_stats(prior), case_stats(args.date)
    lines += ['', '## MLRS cases (blm_case)', '',
              f'| | {prior} | {args.date} | |', '|---|---:|---:|---|']
    rc_old, rc_new = int(cp.get('real_cases') or 0), int(cn.get('real_cases') or 0)
    f_rc = 'FLAG: fewer real cases' if rc_new < rc_old else ''
    if f_rc:
        flags.append(f'blm_case real cases went from {rc_old:,} to {rc_new:,}')
    lines.append(f'| Real cases (Status and Bond record types excluded) | {rc_old:,} | {rc_new:,} | {f_rc} |')
    for k, lab in (('latest_created', 'Latest CREATEDDATE'), ('latest_modified', 'Latest LASTMODIFIEDDATE')):
        o, n = cp.get(k), cn.get(k)
        f = 'FLAG: older than prior' if o and n and n < o else ('FLAG: none parsed' if not n else '')
        if f:
            flags.append(f'blm_case {lab}: {f.replace("FLAG: ", "")} ({n} vs {o})')
        lines.append(f'| {lab} (parsed) | {o} | {n} | {f} |')

    lines += ['', '## NLSDB dates', '', f'| | {prior} | {args.date} | |', '|---|---:|---:|---|']
    for t in ('nlsdb_case', 'nlsdb_case_land'):
        sp, sn = nlsdb_stats(t, prior), nlsdb_stats(t, args.date)
        for k, lab in (('latest_created', 'Created'), ('latest_modified', 'Modified')):
            o, n = sp.get(k), sn.get(k)
            f = 'FLAG: older than prior' if o and n and n < o else ''
            if f:
                flags.append(f'{t} latest {lab}: older than prior ({n} vs {o})')
            lines.append(f'| {t} latest {lab} | {o} | {n} | {f} |')

    lines += ['', '## Mismatches (loaded rows vs delivered)', '']
    lines += [f'- {m}' for m in mismatches] if mismatches else ['None.']
    lines += ['', '## Flags', '']
    lines += [f'- {f}' for f in flags] if flags else ['None.']
    text = '\n'.join(lines) + '\n'
    print(text)
    if args.out:
        with open(args.out, 'w', encoding='utf-8') as f:
            f.write(text)
        print(f'Written to {args.out}')
    return 7 if mismatches else (6 if flags else 0)


if __name__ == '__main__':
    sys.exit(main())
