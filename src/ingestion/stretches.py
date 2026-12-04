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
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from config.settings import _branch_inventory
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


def _backup_projects(backup_upc_root: str) -> Dict[str, Dict]:
    """project name -> {'base': branch, 'patch': branch} - for each project the latest upload (then the most complete) that has defect files."""
    inv = _branch_inventory(backup_upc_root)
    best: Dict[str, Tuple] = {}
    for branch, v in inv.items():
        m = _PROJECT_RE.search(branch.replace("\\", "/"))
        if not m or not v["defects"]:
            continue
        key = (int(v["date"] or 0), len(v["defects"]))
        if m.group(1) not in best or key > best[m.group(1)][0]:
            best[m.group(1)] = (key, branch)
    res = {}
    for proj, (_, branch) in best.items():
        patch = branch if inv[branch]["patching"] else next(
            (b for b, v in inv.items() if v["patching"] and (_PROJECT_RE.search(b.replace("\\", "/")) or [None, ""])[1] == proj), branch)
        res[proj] = {"base": branch, "patch": patch}
    return res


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


def discover_stretches(settings) -> List[Stretch]:
    """The stretches of this survey, in project-name order (S1, S2, ...). Raises when a backup project has no NSV stretch folder."""
    projects = _backup_projects(settings.backup_upc_root)
    nsv = _nsv_stretches(settings.nsv_upc_root)
    if not projects:
        return []
    names = sorted({name for (_, name) in nsv})
    pairs = pair_names(sorted(projects), names)
    missing = [p for p in projects if p not in pairs]
    if missing:
        raise ValueError("No NSV Stretch= folder found for backup project(s): " + "; ".join(missing)
                         + f"  (Stretch folders: {names})")
    result: List[Stretch] = []
    for i, proj in enumerate(sorted(projects), 1):
        want = _norm(pairs[proj])
        cands = [(date, name, dirs) for (date, name), dirs in nsv.items() if _norm(name) == want]
        date, name, dirs = sorted(cands, key=lambda t: (t[0], len(t[1])), reverse=True)[0]       # latest upload of that stretch
        result.append(Stretch(n=i, project=proj, stretch_name=name, nsv_date=date,
                              d_dirs={d: dirs[d] for d in sorted(dirs)},
                              backup_base=projects[proj]["base"], patching_base=projects[proj]["patch"]))
    return result
