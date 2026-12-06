#!/usr/bin/env python3
"""
DLM Extraction Pipeline - Main Execution Entrypoint.
Modular Python application ported from Databricks DLM Extraction Pipeline notebook.
Execution target: AWS EC2 / Linux environment.

Usage:
    python3 main.py --zone East --phase 1 --cycle 1 --upc 20240900000000001
"""

import os
import sys
import argparse
import traceback
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple
import pandas as pd

# Add project root to sys.path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config.settings import PipelineSettings, normalize_upc
from config.table_schema import TableSchemaManager
from src.common.logger import setup_logger, get_logger
from src.common.exceptions import DLMPipelineError, ConfigurationError, DataIngestionError
from src.common.constants import (
    CHILD_10M,
    CHILD_100M,
    PARENT_LENGTH_M,
    TABLE_SPEC,
    CA_CRACK_PCT,
    CA_BI_THRESHOLD,
    CA_RUT_THRESHOLD,
    RAVELLING_RATING_THRESHOLD,
    IRC_TV,
    SRC_10M,
    SRC_100,
    SRC_1KM,
)

# Ingestion
from src.ingestion.tracker_loader import load_tracker_context
from src.ingestion.d2_loader import parse_d2_thresholds, parse_irc_specific_thresholds
from src.ingestion.backup_loader import load_backup_lane_parquets
from src.ingestion.d1_loader import load_d1_context
from src.ingestion.d3_loader import load_d3_conditions
from src.ingestion.d4_loader import load_d4_potholes
from src.ingestion.bronze_loader import load_all_raw_defects
from src.ingestion.stretches import discover_stretches, discover_parts, merge_parts, slice_branch

# Processing
from src.processing.pothole import process_potholes
from src.processing.cracking import (
    calibrate_cracking_with_d2,
    build_cracking_pdf,
    build_cracking_agg_pdf,
    apply_cracking_severity_and_condition,
)
from src.processing.roughness import build_roughness_linear_set
from src.processing.rutting import build_rutting_linear_set
from src.processing.ravelling import build_ravelling_linear_set
from src.processing.pci import load_patching_data, calculate_pci, backfill_pci_to_outputs
from src.processing.road_condition import apply_road_condition
from src.processing.ratings import standardize_and_rate

# Hierarchy
from src.hierarchy.lhs_rhs_builder import build_all_silver_hierarchy
from src.hierarchy.chainage_builder import build_master_chainage

# Output
from src.output.table_writer import TableWriter
from src.output.image_uploader import ImageUploader
from src.output.excel_exporter import export_to_excel
from src.output.csv_exporter import export_to_csv

# Validation
from src.validation.validator import Validator
from src.validation.validation_report import generate_validation_summary, save_validation_report
from src.output.run_logs import RunLog, logs_root
from src.common.fs_utils import write_file_bytes
from src.output.id_keys import apply_run_key, run_key, apply_stretch_key, offset_display_ids, max_display_counter

logger = get_logger("dlm_pipeline")
PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))


def resolve_batch_log_file(batch_file: str) -> str:
    """Local log path for a batch run. Shell LOG_FILE wins when it is not an S3 URI."""
    env_log = os.environ.get("LOG_FILE", "").strip()
    if env_log and not env_log.startswith("s3://"):
        log_dir = os.path.dirname(env_log)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        return env_log

    logs_dir = os.path.join(PROJECT_ROOT, "logs")
    os.makedirs(logs_dir, exist_ok=True)
    stem = os.path.splitext(os.path.basename(batch_file))[0]
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return os.path.join(logs_dir, f"{stem}_{stamp}.log")


def write_batch_summary(summary_path: str, batch_file: str, results: List[Tuple[str, str, Optional[str]]]) -> None:
    """Write a short SUCCESS/FAIL list. Failures include the full traceback."""
    succeeded = sum(1 for _, status, _ in results if status == "SUCCESS")
    failed = len(results) - succeeded
    lines = [
        "BATCH SUMMARY",
        f"batch_file: {batch_file}",
        f"finished: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        f"succeeded: {succeeded}",
        f"failed: {failed}",
        f"total: {len(results)}",
        "",
    ]
    for entry, status, error in results:
        lines.append(f"{status}  {entry}")
        if error:
            lines.append(error.rstrip())
            lines.append("")
    os.makedirs(os.path.dirname(summary_path), exist_ok=True)
    with open(summary_path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines).rstrip() + "\n")


REQUIRED_MODULES = ("openpyxl", "pyarrow", "boto3")


def check_dependencies() -> List[str]:
    """Modules the run needs but this Python does not have (checked once, before any survey starts)."""
    import importlib
    missing = []
    for name in REQUIRED_MODULES:
        try:
            importlib.import_module(name)
        except ImportError:
            missing.append(name)
    return missing


def batch_wants_stretches(entry: str) -> bool:
    """A batch line may end with the word STRETCHES: 'UPC ZONE PHASE CYCLE STRETCHES'."""
    return any(t.lower() in ("stretches", "stretch", "multi") for t in entry.split()[1:])


def parse_batch_entry(entry: str, base_settings: PipelineSettings) -> Tuple[str, str, str, str]:
    """One batch line -> (upc, zone, phase, cycle). Accepts 'UPC ZONE PHASE CYCLE' or 'ZONE PHASE CYCLE UPC';
    the UPC token is the one that has '_' or '/' in it, written either way (N/02018/02001/RJ or N_02018_02001_RJ)."""
    parts = entry.split()
    if len(parts) >= 4:
        if "_" in parts[0] or "/" in parts[0]:
            return normalize_upc(parts[0]), parts[1], parts[2], parts[3]
        return normalize_upc(parts[3]), parts[0], parts[1], parts[2]
    return normalize_upc(entry), base_settings.zone, base_settings.phase, base_settings.cycle


def run_pipeline(settings: PipelineSettings) -> Dict[str, Any]:
    """
    Execute the DLM extraction pipeline for a single UPC. The run log, the DQ report and a run summary are written to
    <silver UPC root>/dlm_logs/ (also when the run fails).
    """
    with RunLog(settings) as run:
        if settings.multi_stretch:
            parts = discover_parts(settings)
            if len(parts) >= 2:
                return _run_parts(run, settings, parts)
        stretches = discover_stretches(settings) if settings.multi_stretch else []
        if len(stretches) == 1 and stretches[0].dropped:
            # the backup holds data for only one of the stretches: build that one with its own deliverables
            import dataclasses
            st = stretches[0]
            logger.warning("Only stretch '%s' has backup data; NOT built (no backup in Bronze): %s", st.project, st.dropped)
            s_1 = dataclasses.replace(settings, multi_stretch=False, d1_dir=st.d_dirs.get(1, ""), d2_dir=st.d_dirs.get(2, ""),
                                      d3_dir=st.d_dirs.get(3, ""), d4_dir=st.d_dirs.get(4, ""),
                                      backup_base_dir=st.backup_base, patching_base_dir=st.patching_base)
            run.result = _run_pipeline(s_1)
            return run.result
        if settings.multi_stretch and len(stretches) < 2:
            logger.warning("Stretch option is on but %d stretch(es) were found - running the survey as a single one", len(stretches))
        run.result = _run_stretches(settings, stretches) if len(stretches) >= 2 else _run_pipeline(settings)
        return run.result


def _run_parts(run: Any, settings: PipelineSettings, parts: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The backup comes in parts of one road (Part-1, Part-2 with an overlap): merge them into one local backup branch and run
    the survey once on it."""
    import dataclasses
    import tempfile
    logger.info("BACKUP PARTS: %d parts of one road are merged (overlap taken from the first listed): %s", len(parts),
                [f"{p['project']} ({p['date']}, {p['rows']} rows)" for p in parts])
    out = tempfile.mkdtemp(prefix="nsv_parts_")
    try:
        rep = merge_parts(parts, out)
        logger.info("BACKUP PARTS merged: %s", rep)
        s_m = dataclasses.replace(settings, multi_stretch=False, backup_base_dir=out,
                                  patching_base_dir=out)
        run.result = _run_pipeline(s_m)
        return run.result
    finally:
        import shutil
        shutil.rmtree(out, ignore_errors=True)


def _run_stretches(settings: PipelineSettings, stretches: List[Any]) -> Dict[str, Any]:
    """Build every stretch of the survey on its own (its own D1 - D4 and lane files), then append the tables and write them
    once under the UPC folder. IDs / display numbers carry the stretch number, the DQ checks are those of each stretch."""
    import dataclasses
    logger.info("=" * 80)
    logger.info("MULTI-STRETCH SURVEY %s P%s C%s: %d stretches", settings.upc, settings.phase, settings.cycle, len(stretches))
    for st in stretches:
        logger.info("  S%d  project : %s | stretch folder : %s (%s) | backup : %s", st.n, st.project, st.stretch_name,
                    st.nsv_date, st.backup_base)
    parts: List[Tuple[Any, Dict[str, Any]]] = []
    offset = 0
    tmp_dirs: List[str] = []
    for st in stretches:
        logger.info("=" * 80)
        logger.info("STRETCH S%d/%d: %s", st.n, len(stretches), st.project)
        b_dir, p_dir = st.backup_base, st.patching_base
        if st.ch_lo is not None or st.ch_hi is not None:        # stretches share one backup: this stretch's chainage slice
            import tempfile
            b_dir = slice_branch(st.backup_base, st.ch_lo, st.ch_hi, tempfile.mkdtemp(prefix=f"nsv_s{st.n}_"))
            p_dir = b_dir if st.patching_base == st.backup_base else slice_branch(
                st.patching_base, st.ch_lo, st.ch_hi, tempfile.mkdtemp(prefix=f"nsv_p{st.n}_"))
            logger.info("Shared backup: stretch S%d takes chainage %s .. %s", st.n, st.ch_lo, st.ch_hi)
            tmp_dirs.extend({b_dir, p_dir})
        s_i = dataclasses.replace(
            settings, multi_stretch=False, d1_dir=st.d_dirs.get(1, ""), d2_dir=st.d_dirs.get(2, ""),
            d3_dir=st.d_dirs.get(3, ""), d4_dir=st.d_dirs.get(4, ""),
            backup_base_dir=b_dir, patching_base_dir=p_dir)
        coll: Dict[str, Any] = {"n": st.n, "display_offset": offset}
        _run_pipeline(s_i, collect=coll)
        offset = max(offset, max_display_counter(coll["tables"]))
        parts.append((st, coll))
    import shutil
    for d in tmp_dirs:
        shutil.rmtree(d, ignore_errors=True)

    tables: Dict[str, pd.DataFrame] = {}
    for name in parts[0][1]["tables"]:
        frames = [c["tables"][name] for _, c in parts if c["tables"].get(name) is not None]
        full = [f for f in frames if not f.empty]
        tables[name] = pd.concat(full, ignore_index=True) if full else frames[0]
    val_parts = []
    for st, c in parts:
        v = c["val"].copy()
        if not v.empty:
            det = v["detail"] if "detail" in v.columns else pd.Series([""] * len(v), index=v.index)
            v["detail"] = [f"[S{st.n}] " + (d if isinstance(d, str) else "") for d in det]
            val_parts.append(v)
    val_all = pd.concat(val_parts, ignore_index=True) if val_parts else pd.DataFrame()

    writer = TableWriter(output_dir=settings.silver_output_dir)
    writer.write_all(tables, upc=settings.upc, phase=str(settings.phase), cycle=int(settings.cycle))
    logger.info("Parquet persistence complete: %d tables written (all %d stretches)", len(tables), len(parts))
    save_validation_report(val_all, f"{logs_root(settings.silver_output_dir)}/dq_report.csv")
    save_validation_report(val_all, os.path.join(
        settings.validation_report_dir, f"validation_{settings.upc}_P{settings.phase}_C{settings.cycle}.csv"))
    n_fail = int((val_all['status'] == 'FAIL').sum()) if not val_all.empty else 0
    if n_fail:
        logger.warning("DQ: %d check(s) FAILED - see %s/dq_report.csv ([S<n>] in the detail column = stretch)",
                       n_fail, logs_root(settings.silver_output_dir))
    # which stretch is which
    q = lambda x: '"' + str(x).replace('"', "'") + '"'
    rows = ["stretch,project,nsv_stretch_folder,nsv_upload,backup_branch,rows"]
    for st, c in parts:
        rows.append(",".join([f"S{st.n}", q(st.project), q(st.stretch_name), st.nsv_date, q(st.backup_base),
                              str(sum(len(v) for v in c["tables"].values() if v is not None))]))
    write_file_bytes(f"{logs_root(settings.silver_output_dir)}/stretch_map.csv", ("\n".join(rows) + "\n").encode("utf-8"))

    excel_path = os.path.join(settings.validation_report_dir, f"DLM_KPI_NEW_{settings.upc}_P{settings.phase}_C{settings.cycle}_"
                                                              f"{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx")
    export_to_excel(tables, excel_path, validation_df=val_all)
    csv_dir = os.path.join(settings.exports_dir, f"{settings.upc}_P{settings.phase}_C{settings.cycle}")
    export_to_csv(tables, csv_dir)
    logger.info("PIPELINE COMPLETED SUCCESSFULLY FOR UPC: %s (%d stretches)", settings.upc, len(parts))
    return {'status': 'SUCCESS', 'upc': settings.upc, 'tables': list(tables.keys()), 'excel_export': excel_path,
            'csv_export_dir': csv_dir, 'stretches': len(parts),
            'validation_summary': val_all['status'].value_counts().to_dict() if not val_all.empty else {},
            'rows': int(sum(len(v) for v in tables.values() if v is not None))}


def _run_pipeline(settings: PipelineSettings, collect: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The ten steps of one UPC. With collect (one stretch of a multi-stretch survey): steps 1 - 9 and the validation run,
    the tables are handed back in collect instead of being written (see _run_stretches)."""
    logger.info("=" * 80)
    logger.info("STARTING DLM EXTRACTION PIPELINE")
    logger.info("UPC: %s | Zone: %s | Phase: %s | Cycle: %s", settings.upc, settings.zone, settings.phase, settings.cycle)
    logger.info("=" * 80)

    # 1. Tracker Context
    logger.info("[Step 1/10] Loading Tracker Context...")
    tracker_ctx = load_tracker_context(
        tracker_path=settings.tracker_excel_path,
        d2_base=settings.d2_dir,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        upc_slash=settings.upc.replace('_', '/'),
    )
    survey_date = tracker_ctx.get('survey_start_date') or datetime.now().date()
    if isinstance(survey_date, datetime):
        run_date = survey_date.date()
    else:
        run_date = survey_date
    display_date_str = run_date.strftime('%d%m%y')
    ca_intervals = {
        d: tracker_ctx.get('defect_standards', {}).get(d, {}).get('interval_m', 100)
        for d in ['ravelling', 'rutting', 'cracking', 'roughness', 'pothole']
    }
    logger.info("Display defect date prefix: %s | Survey intervals: %s", display_date_str, ca_intervals)

    # 2. D2 Thresholds & Standards
    logger.info("[Step 2/10] Parsing D2 Thresholds...")
    d2_thresholds = parse_d2_thresholds(settings.d2_dir)
    irc_thresholds = parse_irc_specific_thresholds(settings.d2_dir, d2_thresholds)

    ca_crack_pct = float(d2_thresholds.get('cracking_pct', CA_CRACK_PCT))
    ca_bi_threshold = float(d2_thresholds.get('roughness_bi', CA_BI_THRESHOLD))
    ca_rut_threshold = float(d2_thresholds.get('rutting_mm', CA_RUT_THRESHOLD))
    ca_ravel_threshold = float(d2_thresholds.get('ravelling', RAVELLING_RATING_THRESHOLD))

    ca_threshold_map = {
        'cracking': ca_crack_pct,
        'roughness': ca_bi_threshold,
        'rutting': ca_rut_threshold,
        'ravelling': ca_ravel_threshold,
    }

    irc_crack_pct = float(irc_thresholds.get('cracking_pct', IRC_TV.get('cracking', 30.0)))
    irc_iri_threshold = float(irc_thresholds.get('roughness_iri', IRC_TV.get('roughness', 2400.0)))
    irc_rut_threshold = float(irc_thresholds.get('rutting_mm', IRC_TV.get('rutting', 10.0)))
    irc_ravel_threshold = float(irc_thresholds.get('ravelling', IRC_TV.get('ravelling', 10.0)))

    # IRC limits used everywhere (10m IRC rows and IRC columns on the parent), from D2 with defaults
    irc_threshold_map = {
        'cracking': irc_crack_pct,
        'roughness': irc_iri_threshold,
        'rutting': irc_rut_threshold,
        'ravelling': irc_ravel_threshold,
    }

    # 3. D1 Context
    logger.info("[Step 3/10] Loading D1 Context...")
    d1_ctx = load_d1_context(settings.d1_dir, upc=settings.upc)

    # 4. Backup & Raw Defect Data
    logger.info("[Step 4/10] Ingesting NSV Backup & Raw Defects...")
    raw_defects = load_all_raw_defects(
        backup_base=settings.backup_base_dir,
        d4_base=settings.d4_dir,
        ca_thresholds=d2_thresholds,
    )

    # 5. D3 Conditions & D4 Potholes
    logger.info("[Step 5/10] Ingesting D3 Conditions and D4 Potholes...")
    d3_conditions = load_d3_conditions(settings.d3_dir)
    d4_potholes = raw_defects.get('pothole', pd.DataFrame())

    # 6. Process Defect DataFrames
    logger.info("[Step 6/10] Processing Defect Tables (Pothole, Cracking, Roughness, Rutting, Ravelling)...")
    output_dfs: Dict[str, pd.DataFrame] = {}

    # Potholes
    output_dfs['master_pothole'] = process_potholes(
        df_pothole_raw=d4_potholes,
        df_cracking_raw=raw_defects.get('cracking', pd.DataFrame()),
        d2_base=settings.d2_dir,
        image_root=settings.deliverable_dir,
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        d1_ctx=d1_ctx,
        tracker_ctx=tracker_ctx,
        run_date=run_date,
    )

    # Cracking
    raw_crack_df = raw_defects.get('cracking', pd.DataFrame())
    calib_crack_df = calibrate_cracking_with_d2(raw_crack_df, settings.d2_dir, ca_crack_pct=ca_crack_pct)

    crack_10m = build_cracking_pdf(
        calib_crack_df,
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        d1_ctx=d1_ctx,
        tracker_ctx=tracker_ctx,
        run_date=run_date,
        ca_crack_pct=ca_crack_pct,
        irc_crack_pct=irc_crack_pct,
    )
    crack_100m = build_cracking_agg_pdf(
        crack_10m,
        bin_m=CHILD_100M,
        level='child_100m',
        ca_crack_pct=ca_crack_pct,
        upc=settings.upc,
    )
    crack_1km = build_cracking_agg_pdf(
        crack_10m,
        bin_m=PARENT_LENGTH_M,
        level='parent',
        ca_crack_pct=ca_crack_pct,
        upc=settings.upc,
    )

    crack_ca = build_cracking_agg_pdf(
        crack_10m,
        bin_m=int(ca_intervals.get('cracking') or CHILD_100M),
        level='child_ca',
        ca_crack_pct=ca_crack_pct,
        upc=settings.upc,
    )

    output_dfs['master_cracking'] = crack_10m
    output_dfs['master_cracking_child_100m'] = crack_100m
    output_dfs['master_cracking_child_ca'] = crack_ca
    output_dfs['master_cracking_parent'] = crack_1km

    # Roughness
    rough_sets = build_roughness_linear_set(
        raw_defects.get('roughness', pd.DataFrame()),
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        d1_ctx=d1_ctx,
        tracker_ctx=tracker_ctx,
        d3_conditions=d3_conditions,
        run_date=run_date,
        ca_bi_threshold=ca_bi_threshold,
        irc_iri_threshold=irc_iri_threshold,
        ca_interval_m=ca_intervals.get('roughness'),
    )
    output_dfs.update(rough_sets)

    # Rutting
    rut_sets = build_rutting_linear_set(
        raw_defects.get('rutting', pd.DataFrame()),
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        d1_ctx=d1_ctx,
        tracker_ctx=tracker_ctx,
        d3_conditions=d3_conditions,
        run_date=run_date,
        ca_rut_threshold=ca_rut_threshold,
        irc_rut_threshold=irc_rut_threshold,
        ca_interval_m=ca_intervals.get('rutting'),
    )
    output_dfs.update(rut_sets)

    # Ravelling
    ravel_sets = build_ravelling_linear_set(
        raw_defects.get('ravelling', pd.DataFrame()),
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=str(settings.cycle),
        d1_ctx=d1_ctx,
        tracker_ctx=tracker_ctx,
        d3_conditions=d3_conditions,
        run_date=run_date,
        ca_ravelling_threshold=ca_ravel_threshold,
        irc_ravelling_threshold=irc_ravel_threshold,
    )
    output_dfs.update(ravel_sets)

    # 7. PCI, Road Condition, NH Ratings, and Cracking Severity
    logger.info("[Step 7/10] Computing PCI, Road Conditions, and Ratings...")
    patching_10m = load_patching_data(settings.patching_base_dir or settings.backup_base_dir)
    pci_lookups = calculate_pci(output_dfs, patching_10m=patching_10m)
    output_dfs = backfill_pci_to_outputs(output_dfs, pci_lookups)

    output_dfs = apply_road_condition(output_dfs, d3_conditions=d3_conditions)
    output_dfs = standardize_and_rate(output_dfs, thresholds=ca_threshold_map)

    # Apply cracking severity and condition formula (Cell 13)
    for c_tbl in ['master_cracking', 'master_cracking_child_100m', 'master_cracking_child_ca', 'master_cracking_parent']:
        if c_tbl in output_dfs:
            output_dfs[c_tbl] = apply_cracking_severity_and_condition(
                output_dfs[c_tbl], ca_crack_pct=ca_crack_pct
            )

    # 8. LHS/RHS Silver Hierarchy & Master Chainage
    logger.info("[Step 8/10] Building Silver Hierarchy & Master Chainage...")
    silver_outputs = build_all_silver_hierarchy(
        output_dfs=output_dfs,
        upc=settings.upc,
        date_str=display_date_str,
        ca_intervals=ca_intervals,
        ca_thresholds=ca_threshold_map,
        irc_thresholds=irc_threshold_map,
    )

    upc_slash = settings.upc.replace('_', '/')
    master_chainage_df = build_master_chainage(
        output_dfs=output_dfs,
        upc=settings.upc,
        upc_slash=upc_slash,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=int(settings.cycle),
    )
    silver_outputs['master_chainage'] = master_chainage_df

    # Build geometry tables
    from src.hierarchy.geometry_builder import build_geometry_tables
    geom_p, geom_c = build_geometry_tables(
        master_chainage_df=master_chainage_df,
        upc=settings.upc,
        project_id=tracker_ctx.get('project_id'),
        nh_number=tracker_ctx.get('nh_number'),
        section_code=tracker_ctx.get('section_code'),
        survey_start_date=tracker_ctx.get('survey_start_date', run_date),
        survey_end_date=tracker_ctx.get('survey_end_date', run_date),
    )
    silver_outputs['geometry_parent'] = geom_p
    silver_outputs['geometry_child'] = geom_c

    # Enforce exact target schemas on all output tables
    from config.table_schema import enforce_table_schema
    for tbl in list(silver_outputs.keys()):
        silver_outputs[tbl] = enforce_table_schema(silver_outputs[tbl], tbl)

    if collect is not None:
        # a stretch of a multi-stretch survey: IDs and display numbers must not repeat in the other stretches
        silver_outputs = apply_stretch_key(silver_outputs, settings.upc, collect["n"])
        silver_outputs = offset_display_ids(silver_outputs, collect.get("display_offset", 0))

    # 9. Defect Images & CDN Upload
    logger.info("[Step 9/10] Processing Defect Image Uploads...")
    # upload log next to the UPC's tables: an image already on the CDN is never uploaded again
    upc_root = settings.silver_output_dir.rstrip("/\\")
    if os.path.basename(upc_root) == "dlm_kpi_new":
        upc_root = os.path.dirname(upc_root)
    uploader = ImageUploader(
        deliverable_dir=settings.deliverable_dir,
        upload_url=settings.image_upload_base_url,
        ledger_path=f"{upc_root}/image_upload_log.csv",
        run_info={'upc': settings.upc, 'phase': settings.phase, 'cycle': settings.cycle},
    )
    for t_img, kind in [('master_pothole', 'pothole'), ('master_cracking_10m', 'cracking')]:
        if t_img in silver_outputs and not silver_outputs[t_img].empty:
            silver_outputs[t_img], img_summary = uploader.process_table_images(
                table_name=t_img,
                df=silver_outputs[t_img],
                defect_type=kind,
            )
            logger.info("Image upload summary for %s: %s", t_img, img_summary)

    # Phase / cycle in every record ID (<UPC>_P<phase>_C<cycle>_...), so the IDs are unique across phases and cycles.
    # After the image upload: the upload log and the CDN image names keep the IDs they were uploaded with.
    silver_outputs, id_changed = apply_run_key(silver_outputs, settings.upc, settings.phase, settings.cycle)
    logger.info("Record IDs now start with %s_: %d ID values updated in %d tables",
                run_key(settings.upc, settings.phase, settings.cycle), sum(id_changed.values()), len(id_changed))

    if collect is not None:
        val_results = Validator(
            new_outputs=silver_outputs, source_dfs=output_dfs, upc=settings.upc, zone=settings.zone,
            phase=str(settings.phase), cycle=int(settings.cycle), ca_intervals=ca_intervals, ca_thresholds=ca_threshold_map,
            stretch=collect["n"],
        ).validate_all()
        collect.update(tables=silver_outputs, val=val_results, run_date=run_date)
        return {'status': 'STRETCH_BUILT', 'upc': settings.upc,
                'rows': int(sum(len(v) for v in silver_outputs.values() if v is not None))}

    # Write tables to Parquet
    writer = TableWriter(output_dir=settings.silver_output_dir)
    write_counts = writer.write_all(silver_outputs, upc=settings.upc, phase=str(settings.phase), cycle=int(settings.cycle))
    logger.info("Parquet persistence complete: %d tables written", len(write_counts))

    # 10. Validation & Exports
    logger.info("[Step 10/10] Executing Validation Checks and Generating Exports...")
    validator = Validator(
        new_outputs=silver_outputs,
        source_dfs=output_dfs,
        upc=settings.upc,
        zone=settings.zone,
        phase=str(settings.phase),
        cycle=int(settings.cycle),
        ca_intervals=ca_intervals,
        ca_thresholds=ca_threshold_map,
    )
    val_results = validator.validate_all()
    summary_text = generate_validation_summary(val_results)
    logger.info(summary_text)

    # Save validation results
    val_out_path = os.path.join(
        settings.validation_report_dir,
        f"validation_{settings.upc}_P{settings.phase}_C{settings.cycle}.csv"
    )
    save_validation_report(val_results, val_out_path)
    # DQ report next to the UPC's Silver tables (latest run), with the V1 - V12 checks
    save_validation_report(val_results, f"{logs_root(settings.silver_output_dir)}/dq_report.csv")
    n_fail = int((val_results['status'] == 'FAIL').sum()) if not val_results.empty else 0
    if n_fail:
        logger.warning("DQ: %d check(s) FAILED - see %s/dq_report.csv", n_fail, logs_root(settings.silver_output_dir))

    # Excel export
    excel_path = os.path.join(
        settings.validation_report_dir,
        f"DLM_KPI_NEW_{settings.upc}_P{settings.phase}_C{settings.cycle}_{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx"
    )
    export_to_excel(silver_outputs, excel_path, validation_df=val_results)

    # CSV export
    csv_dir = os.path.join(
        settings.exports_dir,
        f"{settings.upc}_P{settings.phase}_C{settings.cycle}"
    )
    export_to_csv(silver_outputs, csv_dir)

    logger.info("=" * 80)
    logger.info("PIPELINE COMPLETED SUCCESSFULLY FOR UPC: %s", settings.upc)
    logger.info("=" * 80)

    return {
        'status': 'SUCCESS',
        'upc': settings.upc,
        'tables': list(silver_outputs.keys()),
        'excel_export': excel_path,
        'csv_export_dir': csv_dir,
        'validation_summary': val_results['status'].value_counts().to_dict() if not val_results.empty else {},
        'rows': int(sum(len(v) for v in silver_outputs.values() if v is not None)),
    }


def main():
    parser = argparse.ArgumentParser(description="DLM Extraction Pipeline - EC2 Modular Application")
    parser.add_argument("--zone", type=str, help="Zone identifier (e.g. East, North)")
    parser.add_argument("--phase", type=str, help="Phase identifier (e.g. 1)")
    parser.add_argument("--cycle", type=int, help="Cycle number (e.g. 1)")
    parser.add_argument("--upc", type=str, help="UPC code (e.g. 20240900000000001)")
    parser.add_argument("--batch-file", type=str, help="Path to text file containing list of UPCs (one per line)")
    parser.add_argument("--data-root", type=str, help="Root directory containing input and output datasets")
    parser.add_argument("--env-file", type=str, default=".env", help="Path to .env configuration file")

    args = parser.parse_args()

    # Load settings from CLI + .env
    base_settings = PipelineSettings.from_cli(args, env_file=args.env_file)
    batch_log_path = None
    summary_path = None
    if args.batch_file and os.path.exists(args.batch_file):
        batch_log_path = resolve_batch_log_file(args.batch_file)
        base_settings.log_file = batch_log_path
        summary_path = os.path.splitext(batch_log_path)[0] + "_summary.txt"
    setup_logger(level=base_settings.log_level, log_file=base_settings.log_file)

    missing_modules = check_dependencies()
    if missing_modules:                                  # stop now, not 18 tables later inside every survey
        logger.error("Missing Python module(s): %s. Install with:  pip install -r requirements.txt  "
                     "(in the same venv that runs main.py)", ", ".join(missing_modules))
        sys.exit(2)

    if args.batch_file and os.path.exists(args.batch_file):
        with open(args.batch_file, 'r') as f:
            upcs = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        logger.info("Batch log: %s", batch_log_path)
        logger.info("Batch summary: %s", summary_path)
        logger.info("Running batch execution for %d UPCs from %s", len(upcs), args.batch_file)
        results: List[Tuple[str, str, Optional[str]]] = []
        for index, entry in enumerate(upcs, start=1):
            logger.info("SURVEY START %d/%d: %s", index, len(upcs), entry)
            try:
                upc_val, z_val, p_val, c_val = parse_batch_entry(entry, base_settings)

                upc_settings = PipelineSettings.from_cli(
                    argparse.Namespace(
                        zone=z_val,
                        phase=p_val,
                        cycle=c_val,
                        upc=upc_val,
                        data_root=base_settings.data_root,
                        multi_stretch=batch_wants_stretches(entry),
                    ),
                    env_file=args.env_file,
                )
                run_pipeline(upc_settings)
                results.append((entry, "SUCCESS", None))
                logger.info("SURVEY SUCCESS %d/%d: %s", index, len(upcs), entry)
            except Exception:
                error_text = traceback.format_exc()
                results.append((entry, "FAIL", error_text))
                logger.error("SURVEY FAILED %d/%d: %s\n%s", index, len(upcs), entry, error_text)
            except (KeyboardInterrupt, SystemExit):
                # Ctrl+C / kill / tmux closed: keep what is known and say which surveys did not run
                results.append((entry, "INTERRUPTED", "run stopped while this survey was running - run it again"))
                results += [(e, "NOT RUN", None) for e in upcs[index:]]
                logger.error("BATCH INTERRUPTED at survey %d/%d (%s); %d survey(s) not run", index, len(upcs), entry, len(upcs) - index)
                if summary_path:
                    write_batch_summary(summary_path, args.batch_file, results)
                    logger.info("Batch summary written to %s", summary_path)
                raise
        succeeded = sum(1 for _, status, _ in results if status == "SUCCESS")
        failed = len(results) - succeeded
        logger.info("========== BATCH SUMMARY ==========")
        for entry, status, _ in results:
            logger.info("%s  %s", status, entry)
        logger.info(
            "Batch execution finished. Succeeded: %d / %d  Failed: %d / %d",
            succeeded, len(upcs), failed, len(upcs),
        )
        if summary_path:
            write_batch_summary(summary_path, args.batch_file, results)
            logger.info("Batch summary written to %s", summary_path)
        if failed:
            sys.exit(1)
    else:
        if not base_settings.upc:
            logger.error("UPC parameter is required. Specify via --upc or in .env")
            sys.exit(1)
        run_pipeline(base_settings)


if __name__ == "__main__":
    main()
