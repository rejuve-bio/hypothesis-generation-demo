import os
import shutil
import tempfile

from loguru import logger
from prefect import flow, task
from prefect_dask import DaskTaskRunner

from src.config import Config
from src.db.credible_sets_handler import CredibleSetsHandler
from src.db.gwas_library_handler import GWASLibraryHandler
from src.services.ldsc_precomputed import (
    has_precomputed,
    publish_precomputed,
    reference_fingerprint,
)
from src.tasks.analysis import harmonize_sumstats_with_nextflow
from src.tasks.gene_expression import run_ldsc_analysis, setup_ldsc_environment
from src.tasks.project import download_gwas_source
from src.utils import get_deps

WORK_ROOT = os.path.join("data", "temp", "ldsc_precompute")


@task(log_prints=True)
def list_ldsc_precompute_targets(study_ids=None, force=False):
    """
    GWAS library entries whose OpenTargets study has credible sets (the studies
    that skip fine-mapping at runtime), minus those already precomputed for the
    current LDSC references unless *force*. Returns [(study_id, entry)].
    """
    deps = get_deps()
    gwas_library = deps["gwas_library"]
    storage = deps["storage"]
    wanted = set(study_ids) if study_ids else None
    fingerprint = reference_fingerprint(Config.from_env())

    targets = {}
    ot = CredibleSetsHandler()
    try:
        # One pass in file_id order. get_all_gwas_entries pages by download_count,
        # which changes while the flow runs, so skip/limit paging can miss entries.
        entries = gwas_library.collection.find({}, {"_id": 0}).sort("file_id", 1)
        for entry in entries:
            study_id = GWASLibraryHandler.resolve_opentargets_study_id(entry)
            if not study_id or study_id in targets:
                continue
            if wanted is not None and study_id not in wanted:
                continue
            if not ot.study_has_credible_sets(study_id):
                continue
            if not force and has_precomputed(storage, study_id, fingerprint):
                continue
            targets[study_id] = entry
    finally:
        ot.close()

    if wanted:
        missing = wanted - set(targets)
        if missing:
            logger.info(
                f"[LDSC-PRE] Not queued (no library entry, no OT credible sets, or "
                f"already precomputed): {sorted(missing)}"
            )
    logger.info(f"[LDSC-PRE] {len(targets)} studies to precompute ({fingerprint})")
    return list(targets.items())


@task(log_prints=True, retries=1)
def precompute_ldsc_for_study(study_id, entry):
    """Download, harmonize (OT pass-through) and run cell-type LDSC for one
    study exactly as the analysis pipeline would, then publish to MinIO."""
    deps = get_deps()
    storage = deps["storage"]
    config = Config.from_env()
    fingerprint = reference_fingerprint(config)
    # Unique per run, so two runs of the same study can't delete each other's files.
    os.makedirs(WORK_ROOT, exist_ok=True)
    work_dir = tempfile.mkdtemp(prefix=f"{study_id}_", dir=os.path.abspath(WORK_ROOT))

    try:
        minio_path = entry.get("minio_path")
        if entry.get("downloaded") and minio_path and storage.exists(minio_path):
            gwas_file = download_gwas_source(work_dir, storage, source_minio_path=minio_path)
        else:
            download_url = GWASLibraryHandler.library_download_url(entry)
            if not download_url:
                raise RuntimeError(f"No download URL for library entry {entry.get('file_id')}")
            # No MinIO cache key: a batch run over the library would otherwise
            # copy every raw sumstats file into gwas_cache/ (hundreds of MB each)
            # when only the small LDSC result is kept. The work dir is removed below.
            gwas_file = download_gwas_source(work_dir, storage, source_download_url=download_url)

        # Same N the API passes when the user doesn't override the sample size.
        n = GWASLibraryHandler.resolve_sample_size_info(entry, None).pipeline_value
        harmonized = harmonize_sumstats_with_nextflow(
            gwas_file, work_dir, ref_genome="GRCh38", sample_size=n,
            opentargets_study_id=study_id,
        )
        if isinstance(harmonized, tuple):
            harmonized = harmonized[1]

        output_prefix = os.path.join(work_dir, "ldsc_precompute")
        run_ldsc_analysis(setup_ldsc_environment(work_dir), harmonized, output_prefix)

        if not publish_precomputed(
            storage, study_id, n, fingerprint,
            f"{output_prefix}.cell_type_results.txt",
        ):
            raise RuntimeError(f"MinIO upload failed for {study_id}")
        logger.info(f"[LDSC-PRE] Published {study_id} (N={n}, {fingerprint})")
        return study_id
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


@flow(log_prints=True,
    persist_result=False,
    task_runner=DaskTaskRunner(address=os.getenv("DASK_ADDRESS"))
)
def ldsc_precompute_flow(study_ids: list[str] | None = None, force: bool = False,
                         max_concurrent: int = 3):
    """
    Precompute cell-type LDSC for GWAS library studies that OpenTargets has
    fine-mapped, so the analysis pipeline can fetch the results instead of
    running LDSC (see src/services/ldsc_precomputed.py).
    """
    targets = list_ldsc_precompute_targets.submit(study_ids, force).result()

    computed, failed = [], {}
    for i in range(0, len(targets), max_concurrent):
        batch = targets[i:i + max_concurrent]
        futures = [(sid, precompute_ldsc_for_study.submit(sid, entry)) for sid, entry in batch]
        for sid, future in futures:
            try:
                computed.append(future.result())
            except Exception as e:
                logger.error(f"[LDSC-PRE] {sid} failed: {e}")
                failed[sid] = str(e)
        logger.info(f"[LDSC-PRE] Progress: {i + len(batch)}/{len(targets)}")

    logger.info(f"[LDSC-PRE] Done: {len(computed)} computed, {len(failed)} failed")
    return {"computed": computed, "failed": failed}
