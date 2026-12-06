"""
Several stretches in one survey.

One survey (zone / phase / cycle / UPC) can hold several project stretches, e.g. km 97.6-210.0 of NH-547 and km 0-75.6 of
NH-347. Bronze keeps them apart:

    Source=NSV        .../UPC=<UPC>/year=/month=/day=/Stretch=<project name>/Deliverable=Deliverable - 1..4/...
    Source=NSV_Backup .../UPC=<UPC>/year=/month=/day=/Project=<project name>/Pavement=/Variant=/Lane=L1/...

The single-survey pipeline reads exactly one of them. For a survey that is run with the stretch option, every stretch is
built on its own (its own D1 - D4, its own lane files) and the tables are appended under the one UPC folder
(main.py: _run_stretches). This module finds the stretches and pairs the backup Project= with the NSV Stretch= folder:
the two names are the same project, but the Stretch= folder name can be cut short, so the match is by normalised prefix.

Opt-in only (batch line "UPC ZONE PHASE CYCLE STRETCHES" or NSV_MULTI_STRETCH=1): surveys that have duplicate Project=
branches and work today keep running as before.
"""
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from config.settings import _ROWS_TOLERANCE, _branch_inventory, _branch_rows
from src.common.fs_utils import walk_files
from src.common.logger import get_logger

logger = get_logger("dlm_pipeline")

_STRETCH_RE = re.compile(r"(year=\d+/month=\d+/day=\d+)/Stretch=([^/]+)/Deliverable=Deliverable - (\d)")
_PROJECT_RE = re.compile(r"/Project=([^/]+)")
_MIN_COMMON = 25          # characters two names must share (after normalising) to count as the same project


@dataclass
class Stretch:
    n: int
    project: str                 # backup Project= name
    stretch_name: str            # NSV Stretch= folder name
    nsv_date: str                # year=/month=/day= of the NSV upload used
    d_dirs: Dict[int, str]       # 1..4 -> Deliverable folder
    backup_base: str             # branch that holds the Lane= folders
    patching_base: str
    ch_lo: Optional[float] = None    # shared backup: only backup rows with ch_lo <= Start_Chainage < ch_hi belong to this stretch
    ch_hi: Optional[float] = None
    dropped: List[str] = field(default_factory=list)   # stretches left out because the backup holds no data for them


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


def name_score(a: str, b: str) -> int:
    """How well two project names match: equal > one is the prefix of the other (a cut-short name) > 0 (no match)."""
    na, nb = _norm(a), _norm(b)
    if not na or not nb:
        return 0
    if na == nb:
        return 10_000 + len(na)
    short, long_ = (na, nb) if len(na) <= len(nb) else (nb, na)
    return len(short) if long_.startswith(short) and len(short) >= _MIN_COMMON else 0


def pair_names(projects: List[str], stretch_names: List[str]) -> Dict[str, str]:
    """backup project -> NSV stretch name (best match, one to one). A project without a match is left out;
    a project whose best match is shared with another project raises (cannot tell which is which)."""
    out: Dict[str, str] = {}
    for p in projects:
        scored = sorted(((name_score(p, s), s) for s in stretch_names), reverse=True)
        scored = [x for x in scored if x[0] > 0]
        if not scored:
            continue
        if len(scored) > 1 and scored[0][0] == scored[1][0] and _norm(scored[0][1]) != _norm(scored[1][1]):
            raise ValueError(f"Project '{p}' matches several Stretch folders equally: {scored[0][1]!r}, {scored[1][1]!r}")
        out[p] = scored[0][1]
    owners: Dict[str, str] = {}
    for p, s in out.items():
        if _norm(s) in owners:
            raise ValueError(f"Projects '{owners[_norm(s)]}' and '{p}' both match Stretch '{s}'")
        owners[_norm(s)] = p
    return out


_SUFFIX_RE = re.compile(r"_backup(_[^/]*)?$", re.I)          # 'X_backup', 'X_backup_C', 'X_backup_Jhalanda' are the project X


def base_project(name: str) -> str:
    return _SUFFIX_RE.sub("", name)


def _backup_branches(backup_upc_root: str) -> List[Dict]:
    """Every backup branch that has defect files and a Project= name: {'branch', 'project', 'base', 'date', 'kinds', 'patching'}."""
    out = []
    for branch, v in _branch_inventory(backup_upc_root).items():
        m = _PROJECT_RE.search(branch.replace("\\", "/"))
        if m and v["defects"]:
            out.append({"branch": branch, "project": m.group(1), "base": base_project(m.group(1)), "date": int(v["date"] or 0),
                        "kinds": len(v["defects"]), "patching": bool(v["patching"])})
    return out


def cluster_names(names: List[str]) -> List[List[str]]:
    """Group the Stretch folder names that are the same project (a cut-short name next to the full one). Longest name seeds a cluster."""
    clusters: List[List[str]] = []
    for nm in sorted(set(names), key=lambda x: (-len(x), x)):
        home = next((c for c in clusters if any(name_score(nm, o) > 0 for o in c)), None)
        if home is None:
            clusters.append([nm])
        else:
            home.append(nm)
    return clusters


def pick_branch(cands: List[Dict]) -> Dict:
    """Same rule as the single-survey selector: most defect kinds, then latest upload; among equals keep the ones with (nearly) the most rows."""
    ranked = sorted(cands, key=lambda c: (-c["kinds"], -c["date"], c["branch"]))
    top = [c for c in ranked if c["kinds"] == ranked[0]["kinds"]]
    if len(top) > 1:
        rows = {c["branch"]: _branch_rows(c["branch"]) for c in top}
        known = [r for r in rows.values() if r]
        if known:
            best = max(known)
            top = [c for c in top if rows[c["branch"]] is None or rows[c["branch"]] >= _ROWS_TOLERANCE * best]
    if len(top) > 1:
        # a branch can hold all rows but empty values (e.g. the Rigid copy next to the Flexible one): prefer the one with real values
        vals = {c["branch"]: _branch_values(c["branch"]) for c in top}
        top = sorted(top, key=lambda c: (-vals[c["branch"]], -c["date"], c["branch"]))
    return top[0]


def _branch_values(branch: str) -> int:
    """How many rows of the first lane's Roughness_IRI file hold a real value (first IRI column, else first numeric one); 0 if unreadable."""
    try:
        import pandas as pd
        from src.common.fs_utils import list_dir, read_parquet_df
        lanes = sorted(d.rstrip("/").split("/")[-1] for d in list_dir(branch) if d.rstrip("/").split("/")[-1].startswith("Lane="))
        ld = f"{branch}/{lanes[0]}"
        f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
        df = read_parquet_df(f"{ld}/{f}")
        num = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c]) and c not in ("Start_Chainage", "End_Chainage")]
        col = next((c for c in num if "iri" in c.lower()), num[0] if num else None)
        return int(df[col].notna().sum()) if col else 0
    except Exception:
        return 0


def _fingerprint(branch: str):
    """(rows, short hash) of the first lane's Roughness_IRI file - equal values = the very same data; None if it cannot be read."""
    try:
        import pandas as pd
        from src.common.fs_utils import list_dir, read_parquet_df
        lanes = sorted(d.rstrip("/").split("/")[-1] for d in list_dir(branch) if d.rstrip("/").split("/")[-1].startswith("Lane="))
        ld = f"{branch}/{lanes[0]}"
        f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
        df = read_parquet_df(f"{ld}/{f}")
        return len(df), int(pd.util.hash_pandas_object(df, index=False).sum()) & 0xFFFFFFFF
    except Exception:
        return None


def _nsv_stretches(nsv_upc_root: str) -> Dict[Tuple[str, str], Dict[int, str]]:
    """(date, stretch name) -> {1..4: Deliverable folder} for every Stretch= folder under the NSV UPC folder."""
    root = nsv_upc_root.rstrip("/\\")
    found: Dict[Tuple[str, str], Dict[int, str]] = {}
    for f in walk_files(root):
        norm = f.replace("\\", "/")
        m = _STRETCH_RE.search(norm)
        if not m:
            continue
        date, name, d = m.group(1), m.group(2), int(m.group(3))
        found.setdefault((date, name), {})[d] = norm[: m.end()]          # .../Stretch=<name>/Deliverable=Deliverable - <d>
    return found


_PART_RE = re.compile(r"part[\s_\-]*\d+", re.I)          # 'Backups_Part-1', 'Part 2'
_PART_SUFFIXES = ("_roughness_iri.parquet", "_rutting.parquet", "_raveling.parquet", "_cracking.parquet", "_patching.parquet")


def discover_parts(settings) -> List[Dict]:
    """A survey whose backup is delivered in PARTS ('Backups_Part-1', 'Backups_Part-2') while the NSV data has no Stretch= split:
    the parts are pieces of one road (with an overlap), not separate stretches. Returns the best branch of every part, highest
    priority first (latest upload, then most rows); [] when this is not the case."""
    if _nsv_stretches(settings.nsv_upc_root):
        return []
    by_project: Dict[str, List[Dict]] = {}
    for b in _backup_branches(settings.backup_upc_root):
        if _PART_RE.search(b["project"]):
            by_project.setdefault(b["project"], []).append(b)
    if len(by_project) < 2:
        return []
    parts = [pick_branch(c) for c in by_project.values()]
    for p in parts:
        p["rows"] = _branch_rows(p["branch"]) or 0
    return sorted(parts, key=lambda p: (-p["date"], -p["rows"], p["project"]))


def _chain_col(df) -> Optional[str]:
    return next((c for c in df.columns if str(c).lower() in ("start_chainage", "startchainage")), None)


def merge_parts(parts: List[Dict], out_dir: str) -> Dict[str, int]:
    """Write one merged backup branch (Lane=<L>/merged<suffix>) under out_dir from the parts. Where two parts cover the same
    chainage (the overlap) the higher-priority part's rows are kept and the others' rows inside its range are dropped, per lane and
    file kind. Returns {'<lane>/<suffix>': rows} for the log."""
    import os
    import pandas as pd
    from src.common.fs_utils import list_dir, read_parquet_df, write_parquet_df
    report: Dict[str, int] = {}
    lanes = sorted({ln for p in parts for ln in list_dir(p["branch"]) if ln.startswith("Lane=")})
    for lane in lanes:
        for suf in _PART_SUFFIXES:
            frames, spans = [], []
            for p in parts:                                     # priority order
                ld = f"{p['branch']}/{lane}"
                f = next((x for x in sorted(list_dir(ld)) if x.lower().endswith(suf)), None)
                if not f:
                    continue
                df = read_parquet_df(f"{ld}/{f}")
                cc = _chain_col(df)
                if cc is not None and spans and len(df):
                    ch = pd.to_numeric(df[cc], errors="coerce")
                    inside = pd.Series(False, index=df.index)
                    for lo, hi in spans:
                        inside |= (ch >= lo) & (ch <= hi)
                    df = df[~inside]
                if cc is not None and len(df):
                    ch = pd.to_numeric(df[cc], errors="coerce")
                    if ch.notna().any():
                        spans.append((float(ch.min()), float(ch.max())))
                frames.append(df)
            if not frames:
                continue
            merged = pd.concat(frames, ignore_index=True)
            if _chain_col(merged) is None:
                merged = merged.drop_duplicates()
            write_parquet_df(merged, os.path.join(out_dir, lane, f"merged{suf}") if not out_dir.startswith("s3://")
                             else f"{out_dir}/{lane}/merged{suf}")
            report[f"{lane}/{suf}"] = len(merged)
    return report


def discover_stretches(settings) -> List[Stretch]:
    """The stretches of this survey, in name order (S1, S2, ...).
    The stretches are the NSV Stretch= folders (a cut-short name and its full name count as one). Each gets the backup branch whose
    Project= name matches it (a '_backup...' suffix is ignored); old generic projects ('Asphalt', 'ROOT', 'BT', ...) that match no
    stretch are left out. Raises when a stretch has no backup, or when the backup is ambiguous / has parts without a stretch split.
    Returns [] (= run the survey as one) when only one stretch is found or when two stretches sit on the very same backup data."""
    branches = _backup_branches(settings.backup_upc_root)
    nsv = _nsv_stretches(settings.nsv_upc_root)
    if not branches:
        return []
    if not nsv:
        raise ValueError("The backup has " + str(len({b["project"] for b in branches})) + " project folder(s) (" +
                         "; ".join(sorted({b["project"] for b in branches})) + ") but the NSV data has no Stretch= folders - "
                         "no stretch split to pair them with")
    clusters = cluster_names([name for (_, name) in nsv])
    cands: Dict[int, List[Dict]] = {i: [] for i in range(len(clusters))}
    ignored = []
    for b in branches:
        scores = [(max(name_score(b["base"], nm) for nm in c), i) for i, c in enumerate(clusters)]
        scores = [x for x in scores if x[0] > 0]
        if not scores:
            ignored.append(b["project"])
            continue
        scores.sort(reverse=True)
        if len(scores) > 1 and scores[0][0] == scores[1][0]:
            raise ValueError(f"Backup project '{b['project']}' matches several Stretch folders equally")
        cands[scores[0][1]].append(b)
    if ignored:
        logger.info("Stretches: backup project(s) matching no Stretch folder are left out: %s", sorted(set(ignored)))
    result: List[Stretch] = []
    for i, c in sorted(enumerate(clusters), key=lambda t: t[1][0]):
        if not cands[i]:
            raise ValueError(f"No backup branch (Project=) found for NSV stretch '{c[0]}'")
        best = pick_branch(cands[i])
        nsv_keys = [(date, name) for (date, name) in nsv if name in c]
        date, name = sorted(nsv_keys, key=lambda t: (t[0], len(t[1])), reverse=True)[0]       # latest upload of that stretch
        dirs = nsv[(date, name)]
        patch_c = [x for x in cands[i] if x["patching"]]
        patch = best["branch"] if best["patching"] else (sorted(patch_c, key=lambda x: -x["date"])[0]["branch"] if patch_c else best["branch"])
        result.append(Stretch(n=len(result) + 1, project=c[0], stretch_name=name, nsv_date=date,
                              d_dirs={d: dirs[d] for d in sorted(dirs)}, backup_base=best["branch"], patching_base=patch))
    if len(result) >= 2:
        fps = {st.n: _fingerprint(st.backup_base) for st in result}
        seen: Dict = {}
        for st in result:
            fp = fps[st.n]
            if fp is not None and fp in seen:
                logger.warning("Stretches S%d and S%d sit on the very same backup data (%d rows, hash %08x) - the backup is not split per "
                               "stretch", seen[fp], st.n, fp[0], fp[1])
                if len(set(fps.values())) == 1 and None not in fps.values():
                    split = split_shared_backup(result, getattr(settings, "upc", ""))
                    if split:
                        logger.info("Shared backup: %d stretch(es) kept %s", len(split),
                                    [(st.n, st.ch_lo, st.ch_hi) for st in split])
                        return split
                logger.warning("The survey is NOT run as separate stretches")
                return []
            if fp is not None:
                seen[fp] = st.n
    return result


def _d1_range(st: Stretch, upc: str) -> Optional[Tuple[float, float]]:
    """(min, max) LRMS chainage in metres of the stretch's own D1; None when it cannot be read."""
    try:
        from src.ingestion.d1_loader import load_d1_context
        ch = load_d1_context(st.d_dirs[1], upc).lrms_lookup["chainage"].dropna()
        return (float(ch.min()), float(ch.max())) if len(ch) else None
    except Exception:
        return None


def _branch_range(branch: str) -> Optional[Tuple[float, float]]:
    try:
        import pandas as pd
        from src.common.fs_utils import list_dir, read_parquet_df
        lanes = sorted(d.rstrip("/").split("/")[-1] for d in list_dir(branch) if d.rstrip("/").split("/")[-1].startswith("Lane="))
        ld = f"{branch}/{lanes[0]}"
        f = next(x for x in sorted(list_dir(ld)) if x.lower().endswith("_roughness_iri.parquet"))
        ch = pd.to_numeric(read_parquet_df(f"{ld}/{f}")["Start_Chainage"], errors="coerce").dropna()
        return (float(ch.min()), float(ch.max())) if len(ch) else None
    except Exception:
        return None


_MIN_COVER = 0.5      # a stretch needs at least half of its own D1 chainage range inside the shared backup


def split_shared_backup(result: List[Stretch], upc: str) -> List[Stretch]:
    """Several stretches sit on ONE backup (same data under every Project= name). Each stretch has its own D files (own D1 chainage
    range), so the backup is cut by chainage: a stretch takes the backup rows from the middle between its range and the neighbour's.
    A stretch whose D1 range is mostly outside the backup has no data in Bronze and is left out (listed in .dropped).
    Returns [] when the ranges cannot be read (= the survey runs as one, as before)."""
    rng = {st.n: _d1_range(st, upc) for st in result}
    brng = _branch_range(result[0].backup_base)
    if brng is None or any(v is None for v in rng.values()):
        return []
    keep, dropped = [], []
    for st in result:
        lo, hi = rng[st.n]
        over = max(0.0, min(hi, brng[1]) - max(lo, brng[0]))
        (keep if over / max(hi - lo, 1.0) >= _MIN_COVER else dropped).append(st)
    if not keep:
        return []
    names = [st.project for st in dropped]
    for st in dropped:
        logger.warning("Stretch '%s' (D1 chainage %d..%d) has no backup data (backup covers %d..%d) - left out", st.project,
                       rng[st.n][0], rng[st.n][1], brng[0], brng[1])
    keep.sort(key=lambda st: rng[st.n])
    ranges = [rng[st.n] for st in keep]                      # by the old numbers, before renumbering
    for i, st in enumerate(keep):
        st.n = i + 1
        st.dropped = names
        if len(keep) > 1:                                   # cut half-way between neighbouring ranges; the outer edges stay open
            st.ch_lo = None if i == 0 else (ranges[i - 1][1] + ranges[i][0]) / 2
            st.ch_hi = None if i == len(keep) - 1 else (ranges[i][1] + ranges[i + 1][0]) / 2
    return keep


def slice_branch(branch: str, lo: Optional[float], hi: Optional[float], out_dir: str) -> str:
    """Copy one backup branch to out_dir keeping only rows with lo <= Start_Chainage < hi (None = open). Returns out_dir."""
    import os
    import pandas as pd
    from src.common.fs_utils import list_dir, read_parquet_df, write_parquet_df
    for lane in sorted(x for x in list_dir(branch) if x.startswith("Lane=")):
        for suf in _PART_SUFFIXES:
            f = next((x for x in sorted(list_dir(f"{branch}/{lane}")) if x.lower().endswith(suf)), None)
            if not f:
                continue
            df = read_parquet_df(f"{branch}/{lane}/{f}")
            cc = _chain_col(df)
            if cc is not None:
                ch = pd.to_numeric(df[cc], errors="coerce")
                keep = pd.Series(True, index=df.index)
                if lo is not None:
                    keep &= ch >= lo
                if hi is not None:
                    keep &= ch < hi
                df = df[keep]
            write_parquet_df(df, os.path.join(out_dir, lane, f"sliced{suf}"))
    return out_dir
