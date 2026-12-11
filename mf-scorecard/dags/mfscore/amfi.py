"""Read AMFI's daily NAV file (NAVAll.txt) and pick the funds to score.

The file is plain text, separated by semicolons, with header lines between the
data rows:

    Scheme Code;ISIN Div Payout/ ISIN Growth;ISIN Div Reinvestment;Scheme Name;Plan;Option;Net Asset Value;Date
    Open Ended Schemes(Equity Scheme - Large Cap Fund)      <- scheme type and category
    Axis Mutual Fund                                        <- fund house (AMC)
    120465;INF846K01DP8;-;Axis Large Cap Fund;Direct Plan;Growth Option;75.65;01-Dec-2026

Older files have 6 columns (no Plan and Option); both layouts are handled. The
same category can appear under two spellings ("Equity Scheme - ..." and
"Equity Schemes - ..."), so categories are normalised.
"""
import re

import pandas as pd

from mfscore import config, web

HEADER_RE = re.compile(r"^(Open Ended|Close Ended|Interval Fund) Schemes?\s*\((.*)\)\s*$", re.IGNORECASE)
NOT_GROWTH = ("idcw", "dividend", "bonus", "payout", "reinvest", "income distribution")
GROWTH_WORDS = ("growth", "cumulative")


def download():
    """The current NAVAll.txt as text."""
    return web.get(config.AMFI_NAV_URL).text


def normalize_category(raw):
    """'Equity Schemes - ELSS- Tax Saver Fund' -> 'ELSS'; 'Equity Scheme - Large Cap Fund' -> 'Large Cap'.

    Returns None for anything that is not an equity category.
    """
    if not raw or " - " not in raw:
        return None
    group, name = raw.split(" - ", 1)
    if not group.strip().lower().startswith("equity scheme"):
        return None
    name = name.strip()
    if "elss" in name.lower():
        return "ELSS"
    name = re.sub(r"\s+fund$", "", name, flags=re.IGNORECASE).strip()
    return re.sub(r"\s+", " ", name)


def is_direct_growth(plan, option, name):
    """True for the Direct plan, Growth option of a scheme.

    Uses the Plan and Option columns when filled, otherwise the scheme name.
    Direct plans carry no distributor commission, so funds are compared on
    the same cost basis.
    """
    name_l = (name or "").lower()
    plan_l = (plan or "").strip().lower()
    option_l = (option or "").strip().lower()
    if "segregated" in name_l:
        return False
    plan_text = plan_l or name_l
    option_text = option_l or name_l
    if "direct" not in plan_text:
        return False
    if any(word in option_text for word in NOT_GROWTH):
        return False
    return any(word in option_text for word in GROWTH_WORDS)


def parse(text):
    """All data rows of NAVAll.txt as a DataFrame (one row per scheme code)."""
    rows = []
    scheme_type = category_raw = amc = None
    for line in text.splitlines():
        line = line.strip()
        if not line or line.lower().startswith("scheme code"):
            continue
        header = HEADER_RE.match(line)
        if header:
            scheme_type, category_raw = header.group(1).title(), header.group(2).strip()
            amc = None
            continue
        fields = [field.strip() for field in line.split(";")]
        if len(fields) == 1:
            amc = line
            continue
        if not fields[0].isdigit():
            continue
        if len(fields) >= 8:
            code, isin_growth, isin_reinvest, name, plan, option, nav, date = fields[:8]
        elif len(fields) == 6:
            code, isin_growth, isin_reinvest, name, nav, date = fields
            plan = option = ""
        else:
            continue
        rows.append({
            "scheme_code": int(code),
            "scheme_name": name,
            "plan": plan,
            "option": option,
            "amc": amc,
            "scheme_type": scheme_type,
            "category_raw": category_raw,
            "isin": isin_growth if isin_growth not in ("", "-") else None,
            "nav": nav,
            "nav_date": date,
        })
    frame = pd.DataFrame(rows, columns=[
        "scheme_code", "scheme_name", "plan", "option", "amc", "scheme_type",
        "category_raw", "isin", "nav", "nav_date",
    ])
    frame["nav"] = pd.to_numeric(frame["nav"], errors="coerce")
    frame["nav_date"] = pd.to_datetime(frame["nav_date"], format="%d-%b-%Y", errors="coerce").dt.date
    frame["category"] = frame["category_raw"].map(normalize_category)
    return frame.drop_duplicates(subset="scheme_code", keep="last").reset_index(drop=True)


def select_universe(frame, categories=None, benchmark_codes=None, max_nav_age_days=None):
    """Open-ended, Direct-Growth schemes in the chosen categories, plus the benchmark index funds.

    Schemes whose NAV is much older than the file's newest date (closed or
    merged schemes still listed by AMFI) are left out. Returns the rows with
    an ``is_benchmark`` column.
    """
    categories = config.CATEGORIES if categories is None else categories
    benchmark_codes = set(config.BENCHMARKS.values()) if benchmark_codes is None else set(benchmark_codes)
    max_age = config.MAX_NAV_AGE_DAYS if max_nav_age_days is None else max_nav_age_days

    valid = frame.dropna(subset=["nav", "nav_date"])
    valid = valid[valid["nav"] > 0]
    if valid.empty:
        return valid.assign(is_benchmark=pd.Series(dtype=bool))
    newest = max(valid["nav_date"])
    cutoff = newest - pd.Timedelta(days=max_age).to_pytimedelta()
    valid = valid[valid["nav_date"] >= cutoff]

    direct_growth = [
        is_direct_growth(plan, option, name)
        for plan, option, name in zip(valid["plan"], valid["option"], valid["scheme_name"])
    ]
    in_scope = (
        (valid["scheme_type"] == "Open Ended")
        & valid["category"].isin(categories)
        & pd.Series(direct_growth, index=valid.index, dtype=bool)
    )
    is_benchmark = valid["scheme_code"].isin(benchmark_codes)
    universe = valid[in_scope | is_benchmark].copy()
    universe["is_benchmark"] = universe["scheme_code"].isin(benchmark_codes)
    # A benchmark index fund belongs to an index category, not a scored one.
    universe.loc[universe["is_benchmark"], "category"] = "Benchmark"
    return universe.reset_index(drop=True)
