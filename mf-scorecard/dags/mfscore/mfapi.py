"""NAV history of one scheme from mfapi.in (free, no key).

Response shape:
    {"meta": {...}, "data": [{"date": "01-12-2026", "nav": "75.65000"}, ...], "status": "SUCCESS"}
"""
import pandas as pd

from mfscore import config, web


def fetch_history(scheme_code, start_date=None, end_date=None):
    """DataFrame with columns nav_date (datetime.date) and nav (float), oldest first."""
    params = {}
    if start_date is not None:
        params["startDate"] = pd.Timestamp(start_date).strftime("%Y-%m-%d")
    if end_date is not None:
        params["endDate"] = pd.Timestamp(end_date).strftime("%Y-%m-%d")
    payload = web.get(f"{config.MFAPI_URL}/{int(scheme_code)}", params=params or None).json()
    return history_frame(payload, start_date, end_date)


def history_frame(payload, start_date=None, end_date=None):
    data = (payload or {}).get("data") or []
    frame = pd.DataFrame(data, columns=["date", "nav"])
    frame["nav_date"] = pd.to_datetime(frame["date"], format="%d-%m-%Y", errors="coerce")
    frame["nav"] = pd.to_numeric(frame["nav"], errors="coerce")
    frame = frame.dropna(subset=["nav_date", "nav"])
    frame = frame[frame["nav"] > 0]
    # Filter here too, in case the service ignores the date parameters.
    if start_date is not None:
        frame = frame[frame["nav_date"] >= pd.Timestamp(start_date)]
    if end_date is not None:
        frame = frame[frame["nav_date"] <= pd.Timestamp(end_date)]
    frame = frame.sort_values("nav_date").drop_duplicates("nav_date", keep="last")
    frame["nav_date"] = frame["nav_date"].dt.date
    return frame[["nav_date", "nav"]].reset_index(drop=True)
