"""Tests for the LDSC precompute flow's tasks (src/flows/ldsc_precompute.py).
Prefect tasks are called through .fn and their inner tasks are replaced with
plain functions, so no Prefect server, download or LDSC run is involved."""
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import src.flows.ldsc_precompute as lf
import src.services.ldsc_precomputed as pre

RESULTS = "Name\tCoefficient\tCoefficient_std_error\tCoefficient_P_value\nT_cell\t1e-8\t2e-9\t1e-6\n"


class FakeStorage:
    def __init__(self):
        self.objects = {}

    def exists(self, key):
        return key in self.objects

    def upload_file(self, path, key):
        with open(path) as fh:
            self.objects[key] = fh.read()
        return True

    def upload_string(self, data, key):
        self.objects[key] = data
        return True


class FakeCollection:
    def __init__(self, entries):
        self.entries = entries
        self.sorted_by = None

    def find(self, query, projection):
        return self

    def sort(self, key, direction):
        self.sorted_by = (key, direction)
        return sorted(self.entries, key=lambda e: e[key], reverse=direction < 0)


def finngen(code):
    return {"file_id": f"finngen_R12_{code}", "source": "FinnGen", "phenotype_code": code,
            "aws_url": f"https://example.org/finngen_R12_{code}.gz"}


@pytest.fixture
def env(monkeypatch, tmp_path):
    storage = FakeStorage()
    collection = FakeCollection([finngen("B"), finngen("A"), finngen("NO_CS"),
                                 {"file_id": "ukb_x", "source": "UK Biobank"}])
    monkeypatch.setattr(lf, "get_deps", lambda: {
        "storage": storage, "gwas_library": SimpleNamespace(collection=collection),
    })
    monkeypatch.setattr(lf, "reference_fingerprint", lambda config: "fp")
    monkeypatch.setattr(lf.Config, "from_env", staticmethod(lambda: object()))
    ot = MagicMock()
    ot.study_has_credible_sets.side_effect = lambda sid: not sid.endswith("NO_CS")
    monkeypatch.setattr(lf, "CredibleSetsHandler", lambda: ot)
    monkeypatch.setattr(lf, "WORK_ROOT", str(tmp_path / "work"))
    return SimpleNamespace(storage=storage, collection=collection, work_root=tmp_path / "work")


def saved(storage, study_id):
    storage.objects[f"ldsc-precomputed/fp/{study_id}/manifest.json"] = "{}"


def target_ids(**kwargs):
    return [sid for sid, _ in lf.list_ldsc_precompute_targets.fn(**kwargs)]


def test_targets_are_library_studies_with_credible_sets(env):
    assert target_ids() == ["FINNGEN_R12_A", "FINNGEN_R12_B"]


def test_targets_read_library_in_file_id_order(env):
    target_ids()
    assert env.collection.sorted_by == ("file_id", 1)


def test_targets_skip_saved_studies_unless_forced(env):
    saved(env.storage, "FINNGEN_R12_A")
    assert target_ids() == ["FINNGEN_R12_B"]
    assert target_ids(force=True) == ["FINNGEN_R12_A", "FINNGEN_R12_B"]


def test_targets_limited_to_requested_study_ids(env):
    assert target_ids(study_ids=["FINNGEN_R12_B", "FINNGEN_R12_NO_CS"]) == ["FINNGEN_R12_B"]


@pytest.fixture
def run_study(env, monkeypatch):
    """precompute_ldsc_for_study with download, harmonization and LDSC faked."""
    calls = SimpleNamespace(download_kwargs=[], work_dirs=[])

    def fake_download(dest_dir, storage, gwas_library=None, **kwargs):
        calls.download_kwargs.append(kwargs)
        calls.work_dirs.append(dest_dir)
        path = os.path.join(dest_dir, "sumstats.tsv.gz")
        open(path, "w").close()
        return path

    def fake_run_ldsc(ldsc_dir, gwas_file, output_prefix):
        with open(f"{output_prefix}.cell_type_results.txt", "w") as fh:
            fh.write(RESULTS)
        return True

    monkeypatch.setattr(lf, "download_gwas_source", fake_download)
    monkeypatch.setattr(lf, "harmonize_sumstats_with_nextflow", lambda gwas_file, *a, **k: gwas_file)
    monkeypatch.setattr(lf, "setup_ldsc_environment", lambda d: "/opt/ldsc")
    monkeypatch.setattr(lf, "run_ldsc_analysis", fake_run_ldsc)
    monkeypatch.setattr(lf.GWASLibraryHandler, "resolve_sample_size_info",
                        staticmethod(lambda entry, form: SimpleNamespace(pipeline_value=1000)))

    def run(entry=None, study_id="FINNGEN_R12_A"):
        return lf.precompute_ldsc_for_study.fn(study_id, entry or finngen("A"))

    calls.run = run
    return calls


def test_precompute_publishes_result_and_nothing_else(env, run_study):
    assert run_study.run() == "FINNGEN_R12_A"

    assert sorted(env.storage.objects) == [
        "ldsc-precomputed/fp/FINNGEN_R12_A/cell_type_results.txt",
        "ldsc-precomputed/fp/FINNGEN_R12_A/manifest.json",
    ]
    assert pre.has_precomputed(env.storage, "FINNGEN_R12_A", "fp")


def test_precompute_never_caches_raw_download(env, run_study):
    run_study.run()

    (kwargs,) = run_study.download_kwargs
    assert kwargs.get("minio_cache_key") is None
    assert not any(key.startswith("gwas_cache/") for key in env.storage.objects)


def test_precompute_reuses_file_already_in_minio(env, run_study):
    env.storage.objects["gwas_cache/finngen_R12_A.gz"] = "raw"
    entry = {**finngen("A"), "downloaded": True, "minio_path": "gwas_cache/finngen_R12_A.gz"}

    run_study.run(entry=entry)

    (kwargs,) = run_study.download_kwargs
    assert kwargs == {"source_minio_path": "gwas_cache/finngen_R12_A.gz"}


def test_precompute_cleans_up_work_dir_on_failure(env, run_study, monkeypatch):
    monkeypatch.setattr(lf, "run_ldsc_analysis", MagicMock(side_effect=RuntimeError("ldsc failed")))

    with pytest.raises(RuntimeError, match="ldsc failed"):
        run_study.run()

    assert not os.path.exists(run_study.work_dirs[0])
    assert not any(k.startswith("ldsc-precomputed/") for k in env.storage.objects)


def test_precompute_runs_of_same_study_use_separate_work_dirs(env, run_study):
    run_study.run()
    run_study.run()

    first, second = run_study.work_dirs
    assert first != second
    assert os.listdir(env.work_root) == []
