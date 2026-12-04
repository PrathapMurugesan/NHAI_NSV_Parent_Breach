"""Bring raw vendor Cracking files to the pipeline's 10 m template (G5).

The template (what the working surveys have): one row per 10 m segment and lane with
    Start_Chainage, End_Chainage, Area_Sum (m2), Percent_Area (= Area_Sum / 35 * 100), [Start/End_Latitude/Longitude]

Other vendor exports seen in Bronze (all handled here, nothing is hard-coded to a UPC):
  * crack-event rows  - one row per crack: a chainage column and a crack area in mm2
                        (columns 'Crack Area(sq_mm)' / 'Crack Area' / 'AREA', else LENGTH x WIDTH)   -> UP, WB, MH surveys
  * per-sample rows   - one row per metre with a '% cracked' column ('Cracks Percentage')             -> HP survey
Lanes whose file holds neither (e.g. IRI/MPD columns saved under *_Cracking.parquet, or all-zero rows) are skipped with a
warning, so one bad lane file no longer crashes the whole survey. Surveys that already have Percent_Area are returned untouched.
"""
import re
from typing import List, Optional

import numpy as np
import pandas as pd

from src.common.constants import LANE_AREA_10M
from src.common.logger import logger

SEG_M = 10
_AREA_COLS = ("crackareasqmm", "crackarea", "areasqmm", "areamm", "area")        # mm2 unless the name says sq m
_AREA_M2_COLS = ("totalcrackareasqm", "areasqm", "aream2")
_CHAINAGE_COLS = ("chainage", "chainagem")                                         # first match wins ('Chainage' before 'Chainage (m)')
_PCT_COLS = ("crackspercentage", "crackpercentage", "crackspct")
_LAT = ("latitudedeg", "latitude", "lat")
_LON = ("longitudedeg", "longitude", "lon", "long")
_LEN = ("length", "lengthmm")
_WID = ("width", "widthmm", "width2")


def _norm(c) -> str:
    # '%' is kept as 'pct' so a '% Area' summary column is never mistaken for a crack-area column ('area')
    return re.sub(r"[^a-z0-9]", "", str(c).lower().replace("%", "pct"))


def _find(df: pd.DataFrame, names) -> Optional[str]:
    by_norm = {}
    for c in df.columns:
        by_norm.setdefault(_norm(c), c)
    for n in names:
        if n in by_norm:
            return by_norm[n]
    return None


def _num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def _events_to_segments(sub: pd.DataFrame, ch_col: str) -> Optional[pd.DataFrame]:
    ch = _num(sub[ch_col])
    area_col = None
    for n in _AREA_COLS:
        c = _find(sub, (n,))
        if c is not None and _num(sub[c]).notna().any():
            area_col = c
            break
    if area_col is not None:
        area_m2 = _num(sub[area_col]) / 1e6
    else:
        c2 = _find(sub, _AREA_M2_COLS)
        if c2 is not None and _num(sub[c2]).notna().any():
            area_m2 = _num(sub[c2])
        else:
            ln, wd = _find(sub, _LEN), _find(sub, _WID)
            if ln is None or wd is None:
                return None
            area_m2 = _num(sub[ln]) * _num(sub[wd]) / 1e6                          # mm x mm -> m2
    ev = pd.DataFrame({"ch": ch, "area": area_m2})
    lat, lon = _find(sub, _LAT), _find(sub, _LON)
    if lat and lon:
        ev["lat"], ev["lon"] = _num(sub[lat]), _num(sub[lon])
    ev = ev[ev["ch"].notna() & (ev["area"] > 0)]
    if ev.empty:
        return None
    ev["start"] = (np.floor(ev["ch"] / SEG_M) * SEG_M).astype(int)
    g = ev.groupby("start")
    out = pd.DataFrame({"Area_Sum": g["area"].sum().clip(upper=LANE_AREA_10M)})
    if "lat" in ev:
        out["Start_Latitude"], out["Start_Longitude"] = g["lat"].first(), g["lon"].first()
        out["End_Latitude"], out["End_Longitude"] = g["lat"].last(), g["lon"].last()
    full = np.arange(out.index.min(), out.index.max() + SEG_M, SEG_M)              # zero-crack segments inside the surveyed range
    out = out.reindex(full)
    out["Area_Sum"] = out["Area_Sum"].fillna(0.0)
    out["Percent_Area"] = out["Area_Sum"] / LANE_AREA_10M * 100.0
    out.index.name = "Start_Chainage"
    out = out.reset_index()
    out["End_Chainage"] = out["Start_Chainage"] + SEG_M
    return out


def _samples_to_segments(sub: pd.DataFrame, ch_col: str, pct_col: str) -> Optional[pd.DataFrame]:
    d = pd.DataFrame({"ch": _num(sub[ch_col]), "pct": _num(sub[pct_col])})
    lat, lon = _find(sub, _LAT), _find(sub, _LON)
    if lat and lon:
        d["lat"], d["lon"] = _num(sub[lat]), _num(sub[lon])
    d = d[d["ch"].notna() & d["pct"].notna()]
    if d.empty:
        return None
    d["start"] = (np.floor(d["ch"] / SEG_M) * SEG_M).astype(int)
    g = d.groupby("start")
    out = pd.DataFrame({"Percent_Area": g["pct"].mean().clip(0, 100)})
    out["Area_Sum"] = out["Percent_Area"] / 100.0 * LANE_AREA_10M
    if "lat" in d:
        out["Start_Latitude"], out["Start_Longitude"] = g["lat"].first(), g["lon"].first()
        out["End_Latitude"], out["End_Longitude"] = g["lat"].last(), g["lon"].last()
    out.index.name = "Start_Chainage"
    out = out.reset_index()
    out["End_Chainage"] = out["Start_Chainage"] + SEG_M
    return out


def standardize_cracking_layouts(df: pd.DataFrame) -> pd.DataFrame:
    """Return df unchanged when every lane already has Percent_Area, else convert lane by lane (see module doc)."""
    if df is None or df.empty:
        return df
    lane_col = "Lane" if "Lane" in df.columns else ("LANE" if "LANE" in df.columns else None)
    if lane_col is None:
        return df
    pa = _find(df, ("percentarea",))
    lanes = [l for l in df[lane_col].dropna().unique()]
    if pa is not None and all(_num(df.loc[df[lane_col] == l, pa]).notna().any() for l in lanes):
        return df

    parts: List[pd.DataFrame] = []
    for lane in lanes:
        sub = df[df[lane_col] == lane].dropna(axis=1, how="all")
        pa_l = _find(sub, ("percentarea",))
        if pa_l is not None:
            parts.append(sub)                                                       # already template format
            continue
        ch = _find(sub, _CHAINAGE_COLS)
        pct = _find(sub, _PCT_COLS)
        res, kind = None, ""
        if ch is not None:
            res = _events_to_segments(sub, ch)
            kind = "crack-event rows -> 10 m"
            if res is None and pct is not None:
                res = _samples_to_segments(sub, ch, pct)
                kind = "per-sample % rows -> 10 m"
        if res is None:
            logger.warning(
                "Cracking: lane %s has no usable crack data (columns: %s) - lane skipped. Check the Bronze Cracking file.",
                lane, list(sub.columns)[:12])
            continue
        res[lane_col] = lane
        if "Source_Lane_Folder" in sub.columns:
            res["Source_Lane_Folder"] = sub["Source_Lane_Folder"].iloc[0]
        logger.info("Cracking: lane %s converted from %s (%d segments)", lane, kind, len(res))
        parts.append(res)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
