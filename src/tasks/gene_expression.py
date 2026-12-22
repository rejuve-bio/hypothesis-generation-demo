import hashlib
import json
import os
import re
import subprocess
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import cellxgene_census
import filelock
import numpy as np
import pandas as pd
import tiledbsoma as soma
from loguru import logger
from prefect import task
from scipy import sparse
from scipy.stats import pearsonr
from statsmodels.stats.multitest import fdrcorrection

from src.config import Config
from src.utils import get_deps
from src.tasks.ldsc_sumstats import harmonized_to_ldsc_sumstats_zhang
from src.services.ldsc_precomputed import fetch_precomputed, reference_fingerprint
from src.catlas_census_mapping import (
    CatlasMappingError,
    ResolvedCensusCellFilter,
    _escape_soma_string_literal,
    resolve_ldsc_for_census,
)

CENSUS_VERSION = "2024-07-01"

# In-process memoization on top of the disk cache below, so repeated calls
# within the same worker process (e.g. several genes queried against the
# same tissue in one flow run) don't even hit the filesystem twice.
_TISSUE_CONTEXT_CACHE: dict = {}
_TISSUE_CONTEXT_LOCK = threading.Lock()

# all_genes_list is the full, unfiltered Census feature list — it's
# tissue-independent (identical for every tissue at a given CENSUS_VERSION),
# so it's cached once per version here and on disk (see
# _all_genes_cache_path), instead of being duplicated into every tissue's
# meta.json.
_ALL_GENES_CACHE: dict = {}

# Per-tissue locks so concurrent calls for the SAME cold tissue don't both
# download+write at once (the shared _TISSUE_CONTEXT_LOCK above only ever
# guards the dict access itself, not the disk-load/Census-build/disk-save
# path — see _get_or_build_tissue_context). _TISSUE_LOCKS_GUARD only
# protects the registry dict itself, which is cheap and short-held.
_TISSUE_LOCKS_GUARD = threading.Lock()
_TISSUE_LOCKS: dict = {}


def _lock_for_tissue(cell_type: str) -> threading.Lock:
    with _TISSUE_LOCKS_GUARD:
        return _TISSUE_LOCKS.setdefault(cell_type, threading.Lock())


@dataclass
class _TissueCoexpressionContext:
    """Everything needed to answer coexpression queries for a tissue, built
    from a single CellxGene Census download and reused across every gene
    queried against that tissue (in-process, and on disk across runs)."""

    cell_type: str
    obs_joinids: np.ndarray
    cell_sums: np.ndarray
    genes: list          # feature_ids of the top ~15k highly-expressed genes
    gene_index: dict      # feature_id -> column index into `matrix`
    all_genes_list: list  # feature_ids of every gene in the Census dataset
    matrix: sparse.csr_matrix  # raw counts, shape (len(obs_joinids), len(genes))


def _census_obs_axis_query_for_resolved(
    experiment,
    resolved: ResolvedCensusCellFilter,
):
    """Try cell_type labels then CL ids until a query returns > 0 cells."""
    if resolved.skip_coexpression:
        logger.info(
            f"[Census] skip coexpression for ldsc={resolved.ldsc_name!r} "
            f"reason={resolved.skip_reason} ({resolved.source})"
        )
        return None

    for lab in resolved.cell_type_labels:
        esc = _escape_soma_string_literal(lab)
        vf = f"cell_type == '{esc}'"
        try:
            aq = experiment.axis_query(
                measurement_name="RNA",
                obs_query=soma.AxisQuery(value_filter=vf),
            )
            n = len(aq.obs_joinids())
            if n > 0:
                logger.info(
                    f"[Census] ldsc={resolved.ldsc_name!r} matched n={n} via cell_type={lab!r} "
                    f"({resolved.source})"
                )
                return aq
        except Exception as e:
            logger.warning(f"[Census] cell_type filter failed {vf!r}: {e}")

    for cl in resolved.cl_ids:
        esc = _escape_soma_string_literal(cl)
        vf = f"cell_type_ontology_term_id == '{esc}'"
        try:
            aq = experiment.axis_query(
                measurement_name="RNA",
                obs_query=soma.AxisQuery(value_filter=vf),
            )
            n = len(aq.obs_joinids())
            if n > 0:
                logger.info(
                    f"[Census] ldsc={resolved.ldsc_name!r} matched n={n} via {cl} ({resolved.source})"
                )
                return aq
        except Exception as e:
            logger.warning(f"[Census] CL id filter failed {vf!r}: {e}")

    logger.warning(
        f"[Census] no obs for ldsc={resolved.ldsc_name!r} ({resolved.source}) "
        f"labels={resolved.cell_type_labels} cl_ids={resolved.cl_ids}"
    )
    return None


@task(log_prints=True)
def setup_ldsc_environment(base_dir):
    """LDSC is already installed in Docker, just return the path"""
    return "/opt/ldsc"

@task(log_prints=True)
def run_ldsc_analysis(ldsc_dir, gwas_file, output_prefix):
    """ cell-type LDSC: harmonized SSF -> sumstats (HM3 + strand filter), then --h2-cts."""
    config = Config.from_env()
    repo_root = os.path.abspath(config.repo_root)

    output_dir = os.path.dirname(output_prefix)
    if output_dir and not os.path.exists(output_dir):
        os.makedirs(output_dir, exist_ok=True)

    gwas_file = os.path.abspath(gwas_file)
    output_prefix = os.path.abspath(output_prefix)
    output_dir = os.path.dirname(output_prefix)

    ldsc_work_dir = os.path.join(output_dir, "ldsc_analysis")
    os.makedirs(ldsc_work_dir, exist_ok=True)
    sumstats_path = os.path.join(ldsc_work_dir, "zhang.sumstats.gz")

    w_hm3 = config.resolve_ldsc_path(config.ldsc_w_hm3_snplist)
    if not os.path.isfile(w_hm3):
        raise FileNotFoundError(f"LDSC w_hm3.snplist not found: {w_hm3}")
    harmonized_to_ldsc_sumstats_zhang(gwas_file, sumstats_path, w_hm3)

    cts_path = config.resolve_ldsc_path(config.ldsc_cts_file)
    if not os.path.isfile(cts_path):
        raise FileNotFoundError(f"LDSC CTS file not found: {cts_path}")

    # Validate all CTS entries have their ldscore files — fail clearly if any are missing
    missing_cts = []
    with open(cts_path) as fh:
        for raw in fh:
            line = raw.rstrip()
            if not line:
                continue
            parts = line.split()
            if len(parts) < 2:
                continue
            prefix = parts[1]
            abs_prefix = prefix if os.path.isabs(prefix) else os.path.join(repo_root, prefix)
            probe = f"{abs_prefix}1.l2.ldscore.gz"
            if not os.path.isfile(probe):
                missing_cts.append(f"{parts[0]} → {probe}")

    if missing_cts:
        raise FileNotFoundError(
            f"[LDSC] {len(missing_cts)} CTS entries are missing ldscore files:\n"
            + "\n".join(missing_cts[:20])
            + ("\n..." if len(missing_cts) > 20 else "")
        )

    ref_ld_chr = config.get_ldsc_ref_ld_chr()
    w_ld = config.ldsc_w_ld_prefix

    cmd = [
        "/usr/local/bin/ldsc",
        "--h2-cts",
        sumstats_path,
        "--ref-ld-chr",
        ref_ld_chr,
        "--ref-ld-chr-cts",
        cts_path,
        "--w-ld-chr",
        w_ld,
        "--out",
        output_prefix,
    ]
    logger.info(f"[LDSC] cwd={repo_root} ref_ld_chr={ref_ld_chr}")
    logger.info(f"[LDSC] CTS={cts_path}")
    logger.info(f"[LDSC] cmd={' '.join(cmd)}")

    ldsc_tail = deque(maxlen=250)
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        universal_newlines=True,
        cwd=repo_root,
    )
    while True:
        line = process.stdout.readline()
        if line == "" and process.poll() is not None:
            break
        if line:
            stripped = line.rstrip()
            ldsc_tail.append(stripped)
            logger.info(stripped)

    rc = process.poll()
    if rc != 0:
        tail_txt = "\n".join(ldsc_tail)
        logger.error(
            f"[LDSC] command failed rc={rc}\n"
            f"[LDSC] cmd={' '.join(cmd)}\n"
            f"[LDSC] --- output (last {len(ldsc_tail)} lines) ---\n{tail_txt}"
        )
        # Keep exception message bounded for Prefect UI
        snippet = tail_txt[-3500:] if len(tail_txt) > 3500 else tail_txt
        raise RuntimeError(
            f"LDSC --h2-cts exited with code {rc}. Check logs for full output. "
            f"Last lines from ldsc.py:\n{snippet}"
        )

    if os.path.isfile(sumstats_path):
        try:
            os.remove(sumstats_path)
            logger.info(f"[LDSC] Removed intermediate: {sumstats_path}")
        except OSError as e:
            logger.warning(f"[LDSC] Could not remove {sumstats_path}: {e}")

    logger.info("LDSC Zhang --h2-cts completed successfully")
    return True


@task(log_prints=True)
def process_ldsc_results(results_dir, output_prefix, top_n=10):
    """Process LDSC results"""
    result_file = Path(results_dir) / f"{output_prefix}.cell_type_results.txt"
    
    if not result_file.exists():
        raise FileNotFoundError(f"LDSC results file not found: {result_file}")
    
    logger.info(f"Reading LDSC results from: {result_file}")
    df = pd.read_csv(result_file, sep="\t")
    p_col = "Coefficient_P_value" if "Coefficient_P_value" in df.columns else df.columns[3]
    coef_col = "Coefficient" if "Coefficient" in df.columns else df.columns[1]

    try:
        _, df["FDR"] = fdrcorrection(df[p_col].fillna(1).astype(float).values)
    except Exception as e:
        logger.warning(f"[LDSC] statsmodels FDR failed ({e}), skipping FDR column")
        df["FDR"] = np.nan

    ranked_path = Path(results_dir) / f"{output_prefix}_ranked.csv"
    df.sort_values(p_col).to_csv(ranked_path, index=False)
    logger.info(f"[LDSC] Ranked results saved to {ranked_path}")

    df_filtered = df[df[p_col] < 0.01]
    df_sorted = df_filtered.sort_values(by=coef_col, ascending=False)
    top_tissues_df = df_sorted.head(top_n)

    top_tissues = [
        re.sub(r"_\(", "_", name).replace(")", "") 
        for name in top_tissues_df['Name'].tolist()
    ]

    logger.info(
        f"Processed {len(df)} cell types, {len(df_filtered)} p<0.01, returning top {len(top_tissues)}"
    )
    return top_tissues, top_tissues_df.to_dict("records")


@task(log_prints=True)
def map_tissues_to_cellxgene(top_tissues):
    """Map LDSC cell-type names to Catlas / Census metadata for storage and queries."""
    config = Config.from_env()
    results = {}
    for ldsc_name in top_tissues:
        try:
            resolved = resolve_ldsc_for_census(
                ldsc_name,
                repo_root=config.repo_root,
                mapping_json_rel=config.catlas_celltype_cl_mapping_json,
                catlas_aliases_rel=config.catlas_abc_aliases_tsv,
            )
        except CatlasMappingError as e:
            # Defensive backstop: resolve() itself no longer raises for
            # match_method=="no_match", but a genuinely-missing mapping entry
            # (no key in the mapping JSON at all) still does — don't let one
            # bad/missing entry abort mapping for the rest of the batch.
            logger.warning(f"[Mapping] {ldsc_name!r} → skip (unresolvable: {e})")
            resolved = ResolvedCensusCellFilter(
                ldsc_name=ldsc_name, skip_coexpression=True, skip_reason=str(e),
            )
        results[ldsc_name] = {
            "cell_type": ldsc_name,
            "census_mapping_source": resolved.source,
            "census_cell_type_labels": resolved.cell_type_labels,
            "census_cl_ids": resolved.cl_ids,
            "census_skip_coexpression": resolved.skip_coexpression,
            "census_skip_reason": resolved.skip_reason,
        }
        if resolved.skip_coexpression:
            logger.info(f"[Mapping] {ldsc_name!r} → skip ({resolved.skip_reason})")
        else:
            logger.info(
                f"[Mapping] {ldsc_name!r} → census_labels={resolved.cell_type_labels} "
                f"cl_ids={resolved.cl_ids} ({resolved.source})"
            )
    return results


def _resolved_fingerprint(resolved: ResolvedCensusCellFilter) -> str:
    """Short hash of the mapping-resolution output, folded into the cache
    key (see _tissue_cache_paths) so that a change to the underlying Catlas
    mapping files naturally invalidates stale cache entries — a different
    resolution produces a different key, causing a cache miss and rebuild,
    instead of silently reusing a matrix built under an old mapping."""
    fingerprint = json.dumps(
        {
            "source": resolved.source,
            "cell_type_labels": resolved.cell_type_labels,
            "cl_ids": resolved.cl_ids,
        },
        sort_keys=True,
    )
    return hashlib.sha256(fingerprint.encode()).hexdigest()[:12]


def _all_genes_cache_path(cache_dir: Path) -> Path:
    """Shared, tissue-independent cache file for the full Census feature
    list — one per CENSUS_VERSION, reused across every tissue instead of
    being duplicated into each tissue's meta.json."""
    return cache_dir / f"all_genes__{CENSUS_VERSION}.json"


def _load_all_genes_list(cache_dir: Path) -> Optional[list]:
    """Return the shared all-genes list, checking the in-process cache
    first, then disk. Returns None on a cold cache (caller must then build
    it from Census)."""
    with _TISSUE_CONTEXT_LOCK:
        cached = _ALL_GENES_CACHE.get(CENSUS_VERSION)
    if cached is not None:
        return cached

    path = _all_genes_cache_path(cache_dir)
    if not path.exists():
        return None
    try:
        all_genes_list = json.loads(path.read_text())
    except Exception as e:
        logger.warning(f"[Census cache] Failed to load shared all_genes list: {e}. Will rebuild.")
        return None

    with _TISSUE_CONTEXT_LOCK:
        _ALL_GENES_CACHE[CENSUS_VERSION] = all_genes_list
    return all_genes_list


def _save_all_genes_list(cache_dir: Path, all_genes_list: list) -> None:
    """Persist the shared all-genes list once per CENSUS_VERSION. A no-op
    if it's already on disk — it's tissue-independent, so once written for
    this version it never needs to be rewritten."""
    with _TISSUE_CONTEXT_LOCK:
        _ALL_GENES_CACHE[CENSUS_VERSION] = all_genes_list

    path = _all_genes_cache_path(cache_dir)
    if path.exists():
        return
    tmp_path = path.with_name(path.name + f".tmp-{uuid.uuid4().hex}")
    try:
        tmp_path.write_text(json.dumps(all_genes_list))
        os.replace(tmp_path, path)
        logger.info(f"[Census cache] Cached shared all_genes list ({len(all_genes_list)} genes) at {path}")
    except Exception as e:
        logger.warning(f"[Census cache] Failed to persist shared all_genes list: {e}")
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass


def _tissue_cache_paths(cell_type: str, config, resolved: Optional[ResolvedCensusCellFilter] = None) -> dict:
    """Where the (cells x genes) raw-count matrix for a tissue is cached on
    disk, keyed by cell type + Census version + (when available) a
    fingerprint of the mapping resolution."""
    cache_dir = Path(getattr(config, "census_cache_dir", None) or os.path.join(config.data_dir, "census_cache"))
    cache_dir.mkdir(parents=True, exist_ok=True)
    safe_name = re.sub(r"[^A-Za-z0-9_.-]", "_", cell_type)
    key = f"{safe_name}__{CENSUS_VERSION}"
    if resolved is not None:
        key = f"{key}__{_resolved_fingerprint(resolved)}"
    return {
        "matrix": cache_dir / f"{key}.matrix.npz",
        "meta": cache_dir / f"{key}.meta.json",
        "obs": cache_dir / f"{key}.obs_joinids.npy",
        "cellsums": cache_dir / f"{key}.cell_sums.npy",
    }


def _load_tissue_context_from_disk(
    cell_type: str, resolved: ResolvedCensusCellFilter, config
) -> Optional[_TissueCoexpressionContext]:
    paths = _tissue_cache_paths(cell_type, config, resolved)
    if not all(p.exists() for p in paths.values()):
        return None
    try:
        meta = json.loads(paths["meta"].read_text())
        obs_joinids = np.load(paths["obs"])
        cell_sums = np.load(paths["cellsums"])
        matrix = sparse.load_npz(paths["matrix"])
        genes = meta["genes"]

        # all_genes_list is version-scoped, not tissue-scoped — it lives in
        # a shared file (see _load_all_genes_list), not in this tissue's
        # meta.json. Fall back to an old-format meta.json (from before this
        # was split out) if the shared file isn't there for some reason.
        all_genes_list = _load_all_genes_list(paths["matrix"].parent)
        if all_genes_list is None:
            all_genes_list = meta.get("all_genes_list")
        if all_genes_list is None:
            logger.warning(
                f"[Census cache] Cached matrix for {cell_type!r} exists but the shared "
                "all_genes list is missing. Will re-download from Census."
            )
            return None

        return _TissueCoexpressionContext(
            cell_type=cell_type,
            obs_joinids=obs_joinids,
            cell_sums=cell_sums,
            genes=genes,
            gene_index={g: i for i, g in enumerate(genes)},
            all_genes_list=all_genes_list,
            matrix=matrix,
        )
    except Exception as e:
        logger.warning(
            f"[Census cache] Failed to load cached matrix for {cell_type!r}: {e}. "
            "Will re-download from Census."
        )
        return None


_CACHE_LOCK_TIMEOUT_SECONDS = 60


def _cache_lock_path(cache_dir: Path) -> Path:
    return cache_dir / ".cache.lock"


def _cache_lock(cache_dir: Path) -> filelock.FileLock:
    """Cross-process (and cross-thread) lock guarding the publish (rename)
    + eviction cycle for a tissue's cache entry.

    This task runs via DaskTaskRunner, and Dask workers are separate OS
    processes (see docker-compose's dask-worker), not just threads within
    one process — so an in-process threading.Lock alone cannot prevent two
    different tissues' publish+evict cycles (in different processes, or
    different threads of the same process) from interleaving. Concretely,
    without this lock: tissue A's eviction pass can glob the directory
    while tissue B's rename-into-place is only partially complete, or A's
    eviction can run in the gap after B's rename finishes but before B gets
    a chance to protect itself via its own protected_key — in both cases A
    can delete B's just-published (or being-published) files. Wrapping the
    whole rename+evict sequence in one file lock, acquired here with the
    *same lock file path* across every process touching this cache_dir,
    fully serializes those critical sections via the OS-level lock
    (fcntl.flock under the hood on POSIX), closing the race regardless of
    whether the callers are threads or separate processes."""
    return filelock.FileLock(str(_cache_lock_path(cache_dir)), timeout=_CACHE_LOCK_TIMEOUT_SECONDS)


_STALE_TMP_MAX_AGE_SECONDS = 3600  # legitimate writes finish in seconds


def _sweep_stale_tmp_files(cache_dir: Path, max_age_seconds: int = _STALE_TMP_MAX_AGE_SECONDS) -> None:
    """Remove orphaned ".tmp-<uuid>" files left behind by a save that never
    completed — a process hard-killed mid-write (OOM, ``docker compose down
    -t 0``, a reaped Dask worker, etc.) can leave one of these stuck
    forever. _dir_size() (below) deliberately excludes in-flight ".tmp-"
    files from cap accounting so a normal concurrent save-in-progress isn't
    double-counted, but that same exclusion means an orphaned one is
    invisible to the cap and would otherwise silently consume disk space
    outside census_cache_max_bytes indefinitely. Legitimate writes rename
    into place within seconds, so anything older than max_age_seconds is
    safe to assume abandoned."""
    now = time.time()
    for f in cache_dir.glob("*.tmp-*"):
        try:
            if f.is_file() and (now - f.stat().st_mtime) > max_age_seconds:
                f.unlink()
                logger.info(f"[Census cache] Swept stale orphaned temp file {f.name!r}")
        except OSError as e:
            logger.warning(f"[Census cache] Failed to sweep stale temp file {f}: {e}")


def _enforce_cache_size_limit(
    cache_dir: Path, max_bytes: Optional[int], protected_key: Optional[str] = None
) -> None:
    """Evict the least-recently-written cached tissues (by their meta.json
    mtime) until the cache directory's total size is back under max_bytes.
    Simple, dependency-free LRU-by-mtime — no external cache library.

    Also sweeps stale orphaned ".tmp-*" files on every call (see
    _sweep_stale_tmp_files) — this is the natural place, since it already
    runs under the cache lock on every save cycle.

    Callers must hold _cache_lock(cache_dir) for the duration of this call
    (see _save_tissue_context_to_disk) — this function does not lock on its
    own, since it needs to run as part of the same locked critical section
    as the publish (rename) step that precedes it.

    ``protected_key`` (the tissue that was *just* saved by the caller) is
    never a candidate for eviction here — otherwise a single cache cycle
    could evict the entry it just finished writing (e.g. if that one
    tissue's cache alone exceeds max_bytes, or exceeds what's left after
    evicting everything else). If the cache is still over cap once every
    other entry has been evicted, we log a warning and keep the freshly
    written data rather than silently deleting it."""
    _sweep_stale_tmp_files(cache_dir)

    if not max_bytes or max_bytes <= 0:
        return

    def _dir_size() -> int:
        total = 0
        for f in cache_dir.iterdir():
            # Skip in-flight ".tmp-<uuid>" files from a concurrent save —
            # they're not yet part of any committed cache entry (and will
            # either be renamed into place, counting then, or cleaned up on
            # failure), so counting them here would inflate the measured
            # total based on transient, uncommitted state.
            if f.is_file() and ".tmp-" not in f.name:
                try:
                    total += f.stat().st_size
                except OSError:
                    pass
        return total

    total = _dir_size()
    if total <= max_bytes:
        return

    try:
        meta_files = sorted(cache_dir.glob("*.meta.json"), key=lambda p: p.stat().st_mtime)
    except OSError as e:
        logger.warning(f"[Census cache] Could not list cache dir {cache_dir} for eviction: {e}")
        return

    protected_meta_name = f"{protected_key}.meta.json" if protected_key else None
    meta_files = [p for p in meta_files if p.name != protected_meta_name]

    logger.info(
        f"[Census cache] Cache size {total} bytes exceeds cap {max_bytes} bytes — evicting oldest tissues"
    )
    for meta_path in meta_files:
        if total <= max_bytes:
            break
        key = meta_path.name[: -len(".meta.json")]
        entry_files = [
            cache_dir / f"{key}.matrix.npz",
            cache_dir / f"{key}.obs_joinids.npy",
            cache_dir / f"{key}.cell_sums.npy",
            meta_path,
        ]
        freed = 0
        for f in entry_files:
            try:
                if f.exists():
                    freed += f.stat().st_size
                    f.unlink()
            except OSError as e:
                logger.warning(f"[Census cache] Failed to evict {f}: {e}")
        total -= freed
        logger.info(f"[Census cache] Evicted cached tissue {key!r}, freed {freed} bytes")

    if total > max_bytes and protected_key is not None:
        logger.warning(
            f"[Census cache] Cache size {total} bytes still exceeds cap {max_bytes} bytes "
            f"after evicting every other entry — keeping the just-cached tissue {protected_key!r} "
            "rather than deleting the data it just wrote."
        )


def _save_tissue_context_to_disk(
    context: _TissueCoexpressionContext, resolved: ResolvedCensusCellFilter, config
) -> None:
    """Write all 4 cache artifacts atomically: each is written to a temp
    path first and only moved (os.replace, atomic on POSIX same-filesystem)
    into its final path once fully written. A concurrent reader's
    `all(p.exists())` check in _load_tissue_context_from_disk therefore
    never observes a torn/partial file — a path only appears at its final
    name once its contents are complete.

    The expensive part (serializing the matrix/obs/cellsums to temp files)
    happens unlocked, so different tissues can do this concurrently. Only
    the publish (rename into place) + eviction cycle is wrapped in the
    cross-process _cache_lock — see that function's docstring for why an
    in-process lock alone isn't enough here (Dask runs this across separate
    worker processes, not just threads)."""
    paths = _tissue_cache_paths(context.cell_type, config, resolved)
    cache_dir = paths["matrix"].parent
    tmp_suffix = uuid.uuid4().hex
    tmp_paths = {k: p.with_name(p.name + f".tmp-{tmp_suffix}") for k, p in paths.items()}
    try:
        # Open as file handles (not bare path strings) so scipy/numpy don't
        # append their own .npz/.npy suffix to our .tmp-<uuid> filename.
        with open(tmp_paths["matrix"], "wb") as f:
            sparse.save_npz(f, context.matrix)
        with open(tmp_paths["obs"], "wb") as f:
            np.save(f, context.obs_joinids)
        with open(tmp_paths["cellsums"], "wb") as f:
            np.save(f, context.cell_sums)
        # all_genes_list is tissue-independent (identical across every
        # tissue for this CENSUS_VERSION) — it's persisted once, separately,
        # via _save_all_genes_list, instead of being duplicated into every
        # tissue's meta.json.
        tmp_paths["meta"].write_text(json.dumps({
            "genes": context.genes,
        }))

        try:
            with _cache_lock(cache_dir):
                for key in paths:
                    os.replace(tmp_paths[key], paths[key])

                _save_all_genes_list(cache_dir, context.all_genes_list)

                logger.info(
                    f"[Census cache] Cached coexpression matrix for {context.cell_type!r} at {paths['matrix']}"
                )
                just_saved_key = paths["meta"].name[: -len(".meta.json")]
                _enforce_cache_size_limit(
                    cache_dir,
                    getattr(config, "census_cache_max_bytes", None),
                    protected_key=just_saved_key,
                )
        except filelock.Timeout:
            # Another process/thread held the lock past our timeout. Publish
            # unlocked rather than lose this tissue's cache entirely — worst
            # case is a skipped eviction pass this cycle (the next successful
            # save elsewhere will run one), not data loss or corruption,
            # since each individual os.replace is still independently atomic.
            logger.warning(
                f"[Census cache] Timed out waiting for cache lock while publishing "
                f"{context.cell_type!r}; publishing without eviction this cycle."
            )
            for key in paths:
                os.replace(tmp_paths[key], paths[key])
            _save_all_genes_list(cache_dir, context.all_genes_list)
    except Exception as e:
        logger.warning(f"[Census cache] Failed to persist cache for {context.cell_type!r}: {e}")
        for tmp_path in tmp_paths.values():
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass


def _build_tissue_context_from_census(
    cell_type: str, resolved: ResolvedCensusCellFilter
) -> Optional[_TissueCoexpressionContext]:
    """The expensive part: open Census, select cells for the tissue, filter
    to the highly-expressed genes, and download the raw-count matrix for
    every (cell, gene) pair once. This is the "co-expression matrix
    downloading step" — after this runs once per tissue, every subsequent
    gene queried against the same tissue reuses the cached result instead of
    re-downloading it from Census.
    """
    with cellxgene_census.open_soma(census_version=CENSUS_VERSION) as census:
        experiment = census["census_data"]["homo_sapiens"]

        axis_query = _census_obs_axis_query_for_resolved(experiment, resolved)
        if axis_query is None:
            return None

        obs_joinids = axis_query.obs_joinids().to_numpy()
        logger.info(f"Found {len(obs_joinids)} cells for ldsc cell type '{cell_type}'")

        if len(obs_joinids) > 100000:
            obs_joinids = obs_joinids[:100000]
        n = len(obs_joinids)

        if n == 0:
            logger.warning(f"No cells in join set for ldsc cell type '{cell_type}'")
            return None

        logger.info("Getting library sizes from obs metadata...")
        obs_df = experiment.obs.read(
            coords=(obs_joinids.tolist(),),
            column_names=["soma_joinid", "n_measured_vars"],
        ).concat().to_pandas().set_index("soma_joinid")
        cell_sums = obs_df.loc[obs_joinids, "n_measured_vars"].values.astype(np.float32)
        cell_sums = np.where(cell_sums > 0, cell_sums, 1.0)
        logger.info(f"Loaded library sizes for {n} cells (mean: {np.mean(cell_sums):.0f} counts/cell)")

        logger.info("Loading gene metadata and filtering to highly expressed genes...")
        var_df = experiment.ms["RNA"].var.read(
            column_names=["soma_joinid", "feature_id", "feature_name", "n_measured_obs"]
        ).concat().to_pandas()

        min_cells = max(10, int(n * 0.01))
        var_df_filtered = var_df[var_df["n_measured_obs"] >= min_cells].copy()
        var_df_filtered = var_df_filtered.nlargest(15000, "n_measured_obs").set_index("feature_id")

        genes_filtered = var_df_filtered.index.tolist()
        all_genes_list = var_df.set_index("feature_id").index.tolist()
        gene_joinids = var_df_filtered["soma_joinid"].values
        logger.info(f"Filtered from {len(all_genes_list)} to {len(genes_filtered)} highly expressed genes")

        # The actual matrix download: raw counts for every selected cell x
        # every filtered gene, in one shot — this is what used to be
        # re-fetched from Census on every single gene call.
        logger.info(
            f"[Census] Downloading raw expression matrix for {n} cells x "
            f"{len(genes_filtered)} genes (tissue={cell_type!r})..."
        )
        obs_idx_map = {int(j): i for i, j in enumerate(obs_joinids)}
        gene_idx_map = {int(j): i for i, j in enumerate(gene_joinids)}

        # Accumulate (row, col, value) COO triplets across batches and build
        # the sparse matrix once at the end, instead of repeated
        # lil_matrix.__setitem__ calls per batch (which is O(nnz) overhead
        # per assignment at scale).
        all_rows, all_cols, all_values = [], [], []

        table_iter = experiment.ms["RNA"].X["raw"].read(
            (obs_joinids.tolist(), gene_joinids.tolist())
        ).tables()
        for table in table_iter:
            obs_jids = table["soma_dim_0"].to_numpy()
            gene_jids = table["soma_dim_1"].to_numpy()
            values = table["soma_data"].to_numpy()

            rows = np.fromiter((obs_idx_map.get(int(j), -1) for j in obs_jids), dtype=np.int64, count=len(obs_jids))
            cols = np.fromiter((gene_idx_map.get(int(j), -1) for j in gene_jids), dtype=np.int64, count=len(gene_jids))
            valid = (rows >= 0) & (cols >= 0)
            if np.any(valid):
                all_rows.append(rows[valid])
                all_cols.append(cols[valid])
                all_values.append(values[valid])

        if all_rows:
            matrix = sparse.coo_matrix(
                (np.concatenate(all_values), (np.concatenate(all_rows), np.concatenate(all_cols))),
                shape=(n, len(genes_filtered)),
                dtype=np.float32,
            ).tocsr()
        else:
            matrix = sparse.csr_matrix((n, len(genes_filtered)), dtype=np.float32)
        logger.info(
            f"[Census] Matrix download complete: {matrix.shape[0]} cells x "
            f"{matrix.shape[1]} genes, {matrix.nnz} non-zero entries"
        )

        return _TissueCoexpressionContext(
            cell_type=cell_type,
            obs_joinids=obs_joinids,
            cell_sums=cell_sums,
            genes=genes_filtered,
            gene_index={g: i for i, g in enumerate(genes_filtered)},
            all_genes_list=all_genes_list,
            matrix=matrix,
        )


def _fetch_single_gene_counts(context: _TissueCoexpressionContext, gene: str):
    """Rare path: the gene of interest wasn't among the cached top-expressed
    genes for this tissue. Fetch just its counts column directly instead of
    re-downloading (or invalidating) the shared cached matrix."""
    with cellxgene_census.open_soma(census_version=CENSUS_VERSION) as census:
        experiment = census["census_data"]["homo_sapiens"]
        esc = _escape_soma_string_literal(gene)
        row = experiment.ms["RNA"].var.read(
            column_names=["soma_joinid", "feature_id"],
            value_filter=f"feature_id == '{esc}'",
        ).concat().to_pandas()
        if row.empty:
            return None
        gene_joinid = int(row.iloc[0]["soma_joinid"])

        counts = np.zeros(len(context.obs_joinids), dtype=np.float32)
        obs_idx_map = {int(j): i for i, j in enumerate(context.obs_joinids)}
        table_iter = experiment.ms["RNA"].X["raw"].read(
            (context.obs_joinids.tolist(), [gene_joinid])
        ).tables()
        for table in table_iter:
            obs_jids = table["soma_dim_0"].to_numpy()
            values = table["soma_data"].to_numpy()
            for obs_jid, value in zip(obs_jids, values):
                idx = obs_idx_map.get(int(obs_jid))
                if idx is not None:
                    counts[idx] = value
        return counts


def _get_or_build_tissue_context(cell_type: str, config) -> Optional[_TissueCoexpressionContext]:
    """Return the cached coexpression context for a tissue, building and
    persisting it on first use. Checks the in-process cache, then the disk
    cache, and only falls through to a real Census download as a last
    resort.

    The disk-load / Census-build / disk-save path runs under a per-tissue
    lock (double-checked against the in-process cache) so two concurrent
    calls for the same cold tissue can't both download+write at once — only
    the dict lookup itself needs no lock (a plain read of an already-cached
    entry is safe without one)."""
    with _TISSUE_CONTEXT_LOCK:
        if cell_type in _TISSUE_CONTEXT_CACHE:
            return _TISSUE_CONTEXT_CACHE[cell_type]

    with _lock_for_tissue(cell_type):
        # Re-check now that we hold the per-tissue lock: another thread may
        # have just finished building this tissue's context while we were
        # waiting for the lock.
        with _TISSUE_CONTEXT_LOCK:
            if cell_type in _TISSUE_CONTEXT_CACHE:
                return _TISSUE_CONTEXT_CACHE[cell_type]

        # Resolve first (cheap, in-memory, no Census I/O) so the cache key
        # used for both load and save can incorporate the resolution
        # fingerprint (see _tissue_cache_paths / _resolved_fingerprint).
        resolved = resolve_ldsc_for_census(
            cell_type,
            repo_root=config.repo_root,
            mapping_json_rel=config.catlas_celltype_cl_mapping_json,
            catlas_aliases_rel=config.catlas_abc_aliases_tsv,
        )
        logger.info(
            f"[Census cache] Resolved {cell_type!r} (source={resolved.source}, "
            f"skip={resolved.skip_coexpression})"
        )
        if resolved.skip_coexpression:
            with _TISSUE_CONTEXT_LOCK:
                _TISSUE_CONTEXT_CACHE[cell_type] = None
            return None

        disk_context = _load_tissue_context_from_disk(cell_type, resolved, config)
        if disk_context is not None:
            logger.info(
                f"[Census cache] Using cached coexpression matrix for {cell_type!r} "
                "— skipping Census download entirely"
            )
            with _TISSUE_CONTEXT_LOCK:
                _TISSUE_CONTEXT_CACHE[cell_type] = disk_context
            return disk_context

        context = _build_tissue_context_from_census(cell_type, resolved)
        with _TISSUE_CONTEXT_LOCK:
            _TISSUE_CONTEXT_CACHE[cell_type] = context
        if context is not None:
            _save_tissue_context_to_disk(context, resolved, config)
        return context


@task(log_prints=True)
def get_coexpression_matrix_for_tissue(gene, cell_type, k=500, batch_size=1000):
    """Query CellxGene census for co-expressed genes in the given cell type.

    ``cell_type`` is the LDSC / CTS name (e.g. ``Atrial_Cardiomyocyte``). Catlas TSVs
    resolve it to Census ``cell_type`` strings and/or CL ids.

    The (cells x genes) raw-count matrix for the tissue is downloaded from
    Census once and cached (in-process and on disk, see
    ``_get_or_build_tissue_context``) — this used to be re-downloaded from
    Census on every single call, which was the main bottleneck when several
    genes are queried against the same tissue in one enrichment run.
    """
    config = Config.from_env()
    log_label = cell_type.replace("_", " ").lower()
    logger.info(f"Starting coexpression for gene '{gene}' | ldsc={cell_type!r} (passthrough_label={log_label!r})")

    context = _get_or_build_tissue_context(cell_type, config)
    if context is None:
        return [], [], []

    gene = gene.upper()

    if gene not in context.all_genes_list:
        logger.warning(f"Gene of interest '{gene}' not found in dataset")
        return [], [], context.genes

    if gene in context.gene_index:
        gene_col = context.gene_index[gene]
        gene_counts = np.asarray(context.matrix[:, gene_col].todense()).ravel()
        other_genes = [g for g in context.genes if g != gene]
        other_matrix = context.matrix[:, [context.gene_index[g] for g in other_genes]]
    else:
        # Gene of interest wasn't among the cached top-expressed genes for
        # this tissue — fetch just its column directly rather than
        # invalidating/rebuilding the shared cache.
        logger.info("Gene of interest not in cached filtered set, fetching it directly")
        gene_counts = _fetch_single_gene_counts(context, gene)
        if gene_counts is None:
            logger.warning(
                f"Gene '{gene}' was in feature list but row metadata missing; skipping coexpression"
            )
            return [], [], context.genes
        other_genes = context.genes
        other_matrix = context.matrix

    logger.info(f"Found gene '{gene}' in dataset")

    # Normalize by library size (CPM-like: counts per 10k) then log1p
    gene_expr = np.log1p((gene_counts / context.cell_sums) * 1e4)

    # Filter cells with non-zero expression
    nonzero_mask = gene_expr > 0
    if np.sum(nonzero_mask) < 10:
        logger.warning(
            f"Too few cells with non-zero expression for gene '{gene}' in "
            f"ldsc cell type '{cell_type}'"
        )
        return [], [], context.genes

    gene_expr_sub = gene_expr[nonzero_mask]
    cell_sums_sub = context.cell_sums[nonzero_mask]

    n_sub = len(gene_expr_sub)
    logger.info(f"Gene expressed in {n_sub} cells, computing correlations...")

    other_genes = np.array(other_genes)
    all_expr = np.asarray(other_matrix[nonzero_mask, :].todense())

    logger.info("Normalizing expression matrix...")
    all_expr = (all_expr / cell_sums_sub[:, np.newaxis]) * 1e4
    all_expr = np.log1p(all_expr)

    logger.info("Computing correlations (vectorized pre-filtering)...")

    # Filter genes with sufficient expression (at least 10 cells)
    gene_counts_nonzero = np.sum(all_expr > 0, axis=0)
    valid_genes = gene_counts_nonzero >= 10

    if np.sum(valid_genes) == 0:
        logger.warning("No genes with sufficient expression for correlation")
        return [], [], context.genes

    all_expr_filtered = all_expr[:, valid_genes]
    other_genes_filtered = other_genes[valid_genes]

    # Standardize for correlation
    gene_expr_centered = gene_expr_sub - np.mean(gene_expr_sub)
    other_expr_centered = all_expr_filtered - np.mean(all_expr_filtered, axis=0)

    gene_std = np.std(gene_expr_sub)
    other_std = np.std(all_expr_filtered, axis=0)

    # Avoid division by zero
    valid_std = (gene_std > 1e-10) & (other_std > 1e-10)

    correlations_vec = np.zeros(len(other_genes_filtered))
    if gene_std > 1e-10:
        correlations_vec[valid_std] = np.dot(gene_expr_centered, other_expr_centered[:, valid_std]) / (
            n_sub * gene_std * other_std[valid_std]
        )

    # Get top candidates (top 2000 by absolute correlation for efficiency)
    top_n = min(2000, len(correlations_vec))
    top_indices = np.argsort(np.abs(correlations_vec))[-top_n:]

    logger.info(f"Pre-filtered to top {len(top_indices)} candidates, running scipy.stats.pearsonr...")

    correlations = {}
    for idx in top_indices:
        gene_symbol = other_genes_filtered[idx]
        other_expr = all_expr_filtered[:, idx]

        if np.sum(other_expr > 0) >= 10:
            try:
                corr, p_value = pearsonr(gene_expr_sub, other_expr)
                if p_value <= 0.05 and not np.isnan(corr):
                    correlations[gene_symbol] = corr
            except Exception:
                continue

    logger.info(f"Found {len(correlations)} significant correlations (p <= 0.05)")

    # Sort by correlation and get top k
    sorted_correlations = sorted(correlations.items(), key=lambda x: x[1], reverse=True)

    top_positive = sorted_correlations[:k]
    top_negative = sorted_correlations[-k:]

    # Third element is the enrichment background: the tissue-filtered set,
    # not all_genes_list (the full Census feature table, ordered by Ensembl
    # id, so a slice of it is an alphabetical sample of the genome).
    return top_positive, top_negative, context.genes

@task(log_prints=True)
def run_combined_ldsc_tissue_analysis(munged_file, output_dir, project_id, user_id,
                                      opentargets_study_id=None, sample_size=None):
    """Combined LDSC + tissue analysis as part of main analysis pipeline.

    For OpenTargets studies with precomputed LDSC results in MinIO (see
    src/services/ldsc_precomputed.py) the LDSC run itself is skipped; ranking,
    Census mapping and saving are the same either way.
    """
    analysis_run_id = None

    deps = get_deps()
    gene_expression = deps["gene_expression"]
    storage = deps.get("storage")

    try:
        logger.info("[PIPELINE] Starting combined LDSC + tissue analysis")
        
        # Create work directory for LDSC
        ldsc_work_dir = f"{output_dir}/ldsc_analysis"
        os.makedirs(ldsc_work_dir, exist_ok=True)
        
        # Create analysis run record
        analysis_run_id = gene_expression.create_gene_expression_run(
            gwas_file=munged_file,
            gene_of_interest="project_analysis",  # Indicates project-level analysis
            project_id=project_id,
            user_id=user_id
        )
        
        # Update status to running
        gene_expression.update_gene_expression_run_status(analysis_run_id, 'running')
        
        output_prefix = f"{output_dir}/ldsc_project_analysis"
        ldsc_started = time.monotonic()

        ldsc_source = "computed"
        if opentargets_study_id and storage:
            try:
                fingerprint = reference_fingerprint(Config.from_env())
            except OSError as e:
                logger.warning(f"[PIPELINE] Cannot fingerprint LDSC references ({e}); running LDSC live")
                fingerprint = None
            if fingerprint and fetch_precomputed(
                storage, opentargets_study_id, sample_size, fingerprint,
                f"{output_prefix}.cell_type_results.txt",
            ):
                ldsc_source = "precomputed"

        if ldsc_source == "precomputed":
            logger.info(f"[PIPELINE] Using precomputed LDSC results for {opentargets_study_id}")
            try:
                top_tissues, ldsc_results_data = process_ldsc_results(
                    output_dir, "ldsc_project_analysis", 10
                )
            except Exception as e:
                # A stored result that can't be read must never fail the pipeline.
                logger.warning(
                    f"[PIPELINE] Precomputed LDSC results for {opentargets_study_id} "
                    f"are unusable ({e}); running LDSC live"
                )
                ldsc_source = "computed"

        if ldsc_source == "computed":
            # Step 1: Setup LDSC environment
            logger.info("[PIPELINE] Setting up LDSC environment...")
            ldsc_dir = setup_ldsc_environment(ldsc_work_dir)

            # Step 2: Run LDSC analysis
            logger.info("[PIPELINE] Running LDSC heritability analysis...")
            ldsc_success = run_ldsc_analysis(ldsc_dir, munged_file, output_prefix)

            if not ldsc_success:
                raise RuntimeError("LDSC analysis failed")

            # Step 3: Process LDSC results
            logger.info("[PIPELINE] Processing LDSC results...")
            top_tissues, ldsc_results_data = process_ldsc_results(
                output_dir, "ldsc_project_analysis", 10
            )

        ldsc_seconds = round(time.monotonic() - ldsc_started, 1)
        logger.info(f"[PIPELINE] LDSC results ready in {ldsc_seconds}s ({ldsc_source})")

        if storage and user_id and project_id:
            for suffix in (".cell_type_results.txt", "_ranked.csv"):
                path = f"{output_prefix}{suffix}"
                if os.path.isfile(path):
                    key = f"ldsc/{user_id}/{project_id}/{os.path.basename(path)}"
                    if storage.upload_file(path, key):
                        logger.info(f"[LDSC] Uploaded to MinIO: {key}")
        
        # Step 4: Tissue mapping analysis
        logger.info("[PIPELINE] Running tissue mapping analysis...")

        # Map cell-type labels for CellxGene queries
        ontology_mapping_results = map_tissues_to_cellxgene(top_tissues)

        # Exclude tissues with no Census mapping from what gets saved as LDSC
        # results — the tissue picker (get_ldsc_results_for_project,
        # format='selection') sources its list solely from ldsc_results_collection,
        # so unmapped tissues must not end up there even though LDSC computed
        # valid numbers for them.
        mapped_ldsc_results_data = [
            r for r in ldsc_results_data
            if not ontology_mapping_results.get(r.get('Name', ''), {}).get('census_skip_coexpression')
        ]
        skipped_n = len(ldsc_results_data) - len(mapped_ldsc_results_data)
        if skipped_n:
            logger.info(f"[PIPELINE] Excluding {skipped_n} unmapped tissue(s) from saved LDSC results")

        # Step 5: Save comprehensive results to database
        gene_expression.save_ldsc_results(analysis_run_id, mapped_ldsc_results_data)

        # Save tissue mappings (full set, including skipped, for debugging visibility)
        gene_expression.save_tissue_mappings(analysis_run_id, ontology_mapping_results)

        # Update status to completed
        gene_expression.update_gene_expression_run_status(analysis_run_id, 'ldsc_tissue_completed')

        significant_count = len([t for t in mapped_ldsc_results_data if t.get('Coefficient_P_value', 1) < 0.05])

        logger.info(f"[PIPELINE] LDSC + tissue analysis completed successfully! ({ldsc_source}), Analyzed {len(mapped_ldsc_results_data)} tissues, found {significant_count} significant")

        return {
            "success": True,
            "analysis_run_id": analysis_run_id,
            "ldsc_source": ldsc_source,
            "ldsc_seconds": ldsc_seconds,
            "tissues_analyzed": len(mapped_ldsc_results_data),
            "significant_tissues": significant_count,
            "top_tissues": mapped_ldsc_results_data[:10]
        }
        
    except CatlasMappingError as e:
        logger.error(
            f"[PIPELINE] LDSC tissue mapping failed for {e.ldsc_name!r}: {e}"
        )
        if analysis_run_id:
            gene_expression.update_gene_expression_run_status(analysis_run_id, 'failed')
        raise
    except Exception as e:
        logger.error(f"[PIPELINE] Combined LDSC + tissue analysis failed: {str(e)}")
        if analysis_run_id:
            gene_expression.update_gene_expression_run_status(analysis_run_id, 'failed')
        raise