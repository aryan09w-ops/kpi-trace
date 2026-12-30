"""Partner CSV drops: contract validation, quarantine, and content-hash idempotency."""
import hashlib
import io
import json
from pathlib import Path

import pandas as pd
import yaml

from .config import DATA
from .warehouse import append, transaction

CONTRACTS = yaml.safe_load((Path(__file__).parent / "contracts.yml").read_text())


class ContractViolation(Exception):
    pass


def validate(df: pd.DataFrame, contract: dict):
    """Return (clean typed rows, bad rows with reasons, drift events).

    `df` must be all strings. Every bad row keeps its original values and line number.
    """
    spec, drift = contract["columns"], []
    renames = {alias: name for name, rule in spec.items() for alias in rule.get("aliases", [])
               if alias in df.columns and name not in df.columns}
    drift += [(alias, "renamed") for alias in renames]
    original = df
    df = df.rename(columns=renames)
    missing = [c for c in spec if c not in df.columns]
    if missing:
        raise ContractViolation(f"missing required columns: {missing}")
    drift += [(c, "unexpected") for c in df.columns if c not in spec]

    typed, reasons = {}, pd.Series("", index=df.index)
    for name, rule in spec.items():
        text = df[name].str.strip()
        blank = text.isna() | (text == "")
        if rule["type"] in ("integer", "number"):
            value = pd.to_numeric(text, errors="coerce")
        elif rule["type"] in ("timestamp", "date"):
            value = pd.to_datetime(text, format="ISO8601", errors="coerce")
        else:
            value = text
        broken = value.isna() & ~blank
        if rule["type"] == "integer":
            broken |= value.notna() & (value % 1 != 0)
        if "allowed" in rule:
            broken |= ~blank & ~value.isin(rule["allowed"])
        if "min" in rule:
            broken |= value < rule["min"]
        reasons[blank] += f"{name} is empty; "
        reasons[broken] += f"{name} is invalid; "
        typed[name] = value
    bad = reasons != ""
    clean = pd.DataFrame(typed)[~bad]
    for name, rule in spec.items():
        if rule["type"] == "integer":
            clean[name] = clean[name].astype("int64")
    rejected = pd.DataFrame({
        "line_no": original.index[bad] + 2,  # +1 for the header, +1 for 1-based lines
        "reason": reasons[bad].str.removesuffix("; "),
        "payload": [json.dumps(r) for r in original[bad].fillna("").to_dict("records")]})
    return clean, rejected, drift


def load(con, batch_id: int, landing: Path | None = None) -> int:
    landing = landing or DATA / "landing"
    seen = {name: (version, sha) for name, version, sha in con.execute(
        "SELECT file_name, max(version), arg_max(sha256, version) FROM ops.file_manifest "
        "GROUP BY 1").fetchall()}
    clean_all, bad_all, manifest, drift_all = {f: [] for f in CONTRACTS}, [], [], []

    for feed, contract in CONTRACTS.items():
        for path in sorted(landing.glob(contract["pattern"])):
            content = path.read_bytes()
            sha = hashlib.sha256(content).hexdigest()
            version, old_sha = seen.get(path.name, (0, None))
            if sha == old_sha:
                continue
            entry = [path.name, version + 1, sha, feed]
            try:
                df = pd.read_csv(io.BytesIO(content), dtype="string", keep_default_na=False)
                clean, bad, drift = validate(df, contract)
                ratio = len(bad) / max(len(df), 1)
                if len(df) >= contract["min_rows_for_ratio"] and ratio > contract["max_bad_ratio"]:
                    raise ContractViolation(f"{ratio:.0%} of rows are bad")
            except (ContractViolation, pd.errors.ParserError, pd.errors.EmptyDataError,
                    UnicodeDecodeError) as err:
                manifest.append([*entry, "rejected", 0, 0, str(err), batch_id])
                continue
            clean_all[feed].append(clean.assign(_file_name=path.name))
            if len(bad):
                bad_all.append(bad.assign(feed=feed, file_name=path.name))
            drift_all += [(feed, path.name, col, kind, batch_id) for col, kind in drift]
            manifest.append([*entry, "loaded", len(clean), len(bad), None, batch_id])

    total = 0
    with transaction(con):  # rows, quarantine and manifest land together or not at all
        for feed, frames in clean_all.items():
            frames = [f for f in frames if len(f)]
            if frames:
                total += append(con, CONTRACTS[feed]["table"], pd.concat(frames), batch_id)
        if bad_all:
            append(con, "ops.quarantine", pd.concat(bad_all), batch_id)
        if manifest:
            con.executemany("INSERT INTO ops.file_manifest VALUES (?,?,?,?,?,?,?,?,?)", manifest)
        if drift_all:
            con.executemany("INSERT INTO ops.schema_drift VALUES (?,?,?,?,?)", drift_all)
    return total
