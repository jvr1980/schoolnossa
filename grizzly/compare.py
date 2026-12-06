"""Compare a grizzly output with the table the Python pipeline wrote.

    python grizzly/compare.py ORIGINAL GRIZZLY [--key schulnummer] [--columns a,b] [--show 5]

Cells are compared after normalising: empty text and NaN are null; numbers
(including numeric text such as '47' and '47.0') compare as floats rounded to
6 places; other text is stripped. Prints row/column differences and, per
column, how many cells differ, with examples.
"""
import argparse
import sys

import polars as pl


def load(path: str) -> pl.DataFrame:
    if path.endswith(".parquet"):
        return pl.read_parquet(path)
    return pl.read_csv(path, infer_schema_length=0, encoding="utf8-lossy")


def norm(value):
    if value is None:
        return None
    if isinstance(value, (list, pl.Series)):
        return tuple(round(float(v), 6) for v in value)
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        if value != value:  # NaN
            return None
        return round(float(value), 6)
    text = str(value).strip()
    if text in ("", "nan", "NaN", "None"):
        return None
    try:
        return round(float(text.replace(",", ".")) if text.count(",") == 1 and "." not in text else float(text), 6)
    except ValueError:
        return text


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("original")
    ap.add_argument("grizzly")
    ap.add_argument("--key", default="schulnummer")
    ap.add_argument("--columns", default=None)
    ap.add_argument("--show", type=int, default=3)
    args = ap.parse_args()

    a, b = load(args.original), load(args.grizzly)
    print(f"original {a.shape}, grizzly {b.shape}")
    a_cols, b_cols = list(a.columns), list(b.columns)
    if args.columns:
        wanted = args.columns.split(",")
        a_cols = [c for c in a_cols if c in wanted]
        b_cols = [c for c in b_cols if c in wanted]
    only_a = [c for c in a_cols if c not in b_cols]
    only_b = [c for c in b_cols if c not in a_cols]
    if only_a:
        print(f"columns only in original ({len(only_a)}): {only_a}")
    if only_b:
        print(f"columns only in grizzly ({len(only_b)}): {only_b}")
    common = [c for c in a_cols if c in b_cols]
    if not args.columns and a_cols == b_cols:
        print("column order: same")
    elif not args.columns:
        print("column order: differs" if [c for c in a_cols if c in common] != [c for c in b_cols if c in common] else "column order: same for common columns")

    ka, kb = [str(k) for k in a[args.key].to_list()], [str(k) for k in b[args.key].to_list()]
    if len(set(ka)) != len(ka) or len(set(kb)) != len(kb):
        print("WARNING: duplicate keys")
    missing, extra = sorted(set(ka) - set(kb)), sorted(set(kb) - set(ka))
    if missing:
        print(f"rows only in original ({len(missing)}): {missing[:10]}")
    if extra:
        print(f"rows only in grizzly ({len(extra)}): {extra[:10]}")
    print("row order: same" if ka == kb else "row order: differs")

    ia = {k: i for i, k in enumerate(ka)}
    ib = {k: i for i, k in enumerate(kb)}
    keys = [k for k in ka if k in ib]
    total = 0
    differing_cols = 0
    for col in common:
        va, vb = a[col].to_list(), b[col].to_list()
        diffs = [(k, va[ia[k]], vb[ib[k]]) for k in keys if norm(va[ia[k]]) != norm(vb[ib[k]])]
        if diffs:
            differing_cols += 1
            total += len(diffs)
            print(f"  {col}: {len(diffs)} of {len(keys)} differ, e.g. " +
                  "; ".join(f"{k}: {x!r} vs {y!r}" for k, x, y in diffs[:args.show]))
    print(f"RESULT: {len(common)} common columns, {differing_cols} with differences, {total} differing cells")
    return 0 if total == 0 and not missing and not extra and not only_a and not only_b else 1


if __name__ == "__main__":
    sys.exit(main())
