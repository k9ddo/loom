"""The local embedding models' and local rerankers' files: pinned by revision and sha256,
fetched at the pin, and refused when what is on disk is not the pinned file."""

from __future__ import annotations

import dataclasses
import email.message
import enum
import hashlib
import io
import json
import os
import sys
import tempfile
import threading
import types
import urllib.error
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import pytest

from server.embedding import local_models
from server.embedding.local_models import (
    PINNED,
    PINNED_RERANKERS,
    RERANKERS,
    Listing,
    ModelFileMismatch,
    PinnedModel,
)
from server.settings import settings
from server.settings.catalog import (
    LOCAL_EMBEDDING_MODELS,
    LOCAL_RERANK_MODELS,
    fastembed_installed,
)
from tests.unit.clock_fake import ManualClock

_BODY = {"model.onnx": b"weights", "tokenizer.json": b"{}"}
_TOY = PinnedModel(
    revision="r1",
    files={name: hashlib.sha256(body).hexdigest() for name, body in _BODY.items()},
    max_input_tokens=512,
)


@pytest.fixture
def toy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """A pinned toy model under tmp_path; returns the URLs fetched."""
    fetched: list[str] = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        fetched.append(url)
        return io.BytesIO(_BODY[url.split("/r1/", 1)[1]])

    monkeypatch.setitem(PINNED, "toy", _TOY)
    monkeypatch.setattr(local_models, "_source", lambda alias, family=None: "org/toy")
    monkeypatch.setattr(settings, "local_embedding_model_dir", str(tmp_path))
    monkeypatch.setattr(local_models._OPENER, "open", urlopen)
    return fetched


def test_every_local_alias_is_pinned_to_a_commit_and_file_hashes() -> None:
    assert set(PINNED) == set(LOCAL_EMBEDDING_MODELS)
    assert set(PINNED_RERANKERS) == set(LOCAL_RERANK_MODELS)
    for model in [*PINNED.values(), *PINNED_RERANKERS.values()]:
        assert len(model.revision) == 40 and all(len(sha) == 64 for sha in model.files.values())


def test_every_pinned_name_is_a_relative_path_inside_its_directory() -> None:
    for model in [*PINNED.values(), *PINNED_RERANKERS.values()]:
        for name in model.files:
            path = PurePosixPath(name)
            assert not path.is_absolute() and ".." not in path.parts and "\\" not in name


def test_a_token_budget_holds_a_text_at_the_input_limit() -> None:
    """A query cut to the limit, or a document at it, is always one inference."""
    for model in PINNED.values():
        assert model.max_batch_tokens is None or model.max_batch_tokens >= model.max_input_tokens


def test_a_query_lane_sits_beside_a_token_budget_and_holds_an_eighth_of_it_at_most() -> None:
    """A query on the lane runs beside one budget's inference, so the memory the guides
    give a process holds both: activations grow with the input and its square, so a query
    of an eighth of the budget holds at most an eighth of one budget's. A query is cut to
    the lane, so the lane is within the input limit. Qwen3's lane is the longest query
    the deployment guide times inside a search's bound beside a document at the input
    limit; a longer lane needs that timing again."""
    for model in PINNED.values():
        if model.query_lane_tokens is not None:
            assert model.max_batch_tokens is not None
            assert 8 * model.query_lane_tokens <= model.max_batch_tokens
            assert model.query_lane_tokens <= model.max_input_tokens
    assert PINNED["qwen3-0.6b"].query_lane_tokens == 96


def test_fastembed_knows_each_alias_source_and_files() -> None:
    """Also checked by the image build (`fetch`), where fastembed is installed."""
    pytest.importorskip("fastembed")
    local_models.check_listing()
    assert all("/" in local_models._source(alias) for alias in PINNED)
    assert all("/" in local_models._source(alias, RERANKERS) for alias in PINNED_RERANKERS)


@pytest.mark.parametrize("family", local_models.FAMILIES, ids=lambda f: f.label)
def test_a_file_fastembed_loads_but_the_pins_lack_is_refused(
    monkeypatch: pytest.MonkeyPatch, family: local_models.Family
) -> None:
    listing = {"model_file": "model.onnx", "additional_files": ["model.onnx_data"]}
    monkeypatch.setattr(
        local_models, "FAMILIES", (dataclasses.replace(family, pins={"toy": _TOY}),)
    )
    monkeypatch.setattr(local_models, "_described", lambda alias, family=None: listing)
    with pytest.raises(ModelFileMismatch, match=f"{family.label}:toy pins no .*model.onnx_data"):
        local_models.check_listing()


def test_missing_files_are_fetched_at_the_pinned_revision(toy: list[str], tmp_path: Path) -> None:
    where = local_models.model_dir("toy")
    assert where == tmp_path / "toy" / "r1"
    assert sorted(toy) == [
        "https://huggingface.co/org/toy/resolve/r1/model.onnx",
        "https://huggingface.co/org/toy/resolve/r1/tokenizer.json",
    ]
    assert (where / "model.onnx").read_bytes() == b"weights"
    local_models.model_dir("toy")
    assert len(toy) == 2  # checked on disk, not fetched again


def test_a_fetched_file_that_is_not_the_pinned_one_never_lands(
    toy: list[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setitem(_BODY, "model.onnx", b"other weights")
    with pytest.raises(ModelFileMismatch):
        local_models.model_dir("toy")
    assert list((tmp_path / "toy" / "r1").iterdir()) == []  # nor its temp file


def test_service_download_stages_only_unverified_bytes(
    toy: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    staging = tmp_path / "download"
    staging.mkdir()

    def observe(url: str, timeout: float) -> io.BytesIO:
        assert len(list(staging.glob("*.partial"))) == 1
        return io.BytesIO(_BODY[url.rsplit("/", 1)[1]])

    monkeypatch.setattr(local_models._OPENER, "open", observe)
    where = local_models.model_dir("toy", staging=staging)
    assert (where / "model.onnx").read_bytes() == b"weights"
    assert not list(staging.iterdir())


def test_a_download_cut_off_leaves_nothing_behind(
    toy: list[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class CutOff(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            raise ConnectionResetError("cut off")

    monkeypatch.setattr(local_models._OPENER, "open", lambda url, timeout: CutOff())
    with pytest.raises(ConnectionResetError):
        local_models.model_dir("toy")
    assert list((tmp_path / "toy" / "r1").iterdir()) == []


def _status(code: int, retry_after: str | None = None) -> urllib.error.HTTPError:
    headers = email.message.Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return urllib.error.HTTPError("https://huggingface.co/", code, "status", headers, None)


# The answers queued for each file before its body, and the pauses between them.
_Answers = tuple[dict[str, list[urllib.error.HTTPError]], ManualClock]


@pytest.fixture
def answers(toy: list[str], monkeypatch: pytest.MonkeyPatch) -> _Answers:
    """`model.onnx`'s answers before its file, an error each (raised in order), the
    requests in `toy`, and the pauses between them on a manual clock."""
    queued: dict[str, list[urllib.error.HTTPError]] = {"model.onnx": []}
    clock = ManualClock()

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        toy.append(url)
        name = url.rsplit("/", 1)[1]
        if queued.get(name):
            raise queued[name].pop(0)
        return io.BytesIO(_BODY[name])

    monkeypatch.setattr(local_models._OPENER, "open", urlopen)
    monkeypatch.setattr(local_models.time, "sleep", clock.sleep)
    return queued, clock


def test_a_busy_host_is_asked_again_after_its_retry_after(
    toy: list[str], answers: _Answers
) -> None:
    queued, clock = answers
    queued["model.onnx"] = [_status(429, "3"), _status(503)]
    where = local_models.model_dir("toy")
    assert (where / "model.onnx").read_bytes() == b"weights"  # checked by its sha256
    assert sum(u.endswith("/model.onnx") for u in toy) == 3
    assert clock.sleeps == [3.0, 2.0]  # its Retry-After, then the backoff's second pause


def test_a_host_busy_every_time_is_asked_a_bounded_number_of_times(
    toy: list[str], answers: _Answers, tmp_path: Path
) -> None:
    queued, clock = answers
    queued["model.onnx"] = [_status(429, "600") for _ in range(5)]
    with pytest.raises(urllib.error.HTTPError, match="429"):
        local_models.model_dir("toy")
    assert sum(u.endswith("/model.onnx") for u in toy) == local_models._FETCH_ATTEMPTS
    assert clock.sleeps == [local_models._RETRY_PAUSE_MAX_S] * 2  # the Retry-After, capped
    assert not (tmp_path / "toy" / "r1" / "model.onnx").exists()


def test_any_other_status_is_raised_at_once(toy: list[str], answers: _Answers) -> None:
    queued, clock = answers
    queued["model.onnx"] = [_status(404), _status(404)]
    with pytest.raises(urllib.error.HTTPError, match="404"):
        local_models.model_dir("toy")
    assert sum(u.endswith("/model.onnx") for u in toy) == 1 and clock.sleeps == []


_NESTED = {"onnx/model.onnx": b"graph", "onnx/model.onnx_data": b"weights", "tokenizer.json": b"{}"}


@pytest.fixture
def nested(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """A pinned toy model whose files sit in a subdirectory of its repository."""
    fetched: list[str] = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        fetched.append(url)
        return io.BytesIO(_NESTED[url.split("/r1/", 1)[1]])

    pin = PinnedModel(
        revision="r1",
        files={name: hashlib.sha256(body).hexdigest() for name, body in _NESTED.items()},
        max_input_tokens=512,
    )
    monkeypatch.setitem(PINNED, "toy", pin)
    monkeypatch.setattr(local_models, "_source", lambda alias, family=None: "org/toy")
    monkeypatch.setattr(settings, "local_embedding_model_dir", str(tmp_path))
    monkeypatch.setattr(local_models._OPENER, "open", urlopen)
    return fetched


def test_a_file_in_a_subdirectory_is_fetched_into_it(nested: list[str], tmp_path: Path) -> None:
    where = local_models.model_dir("toy")
    assert "https://huggingface.co/org/toy/resolve/r1/onnx/model.onnx" in nested
    assert (where / "onnx" / "model.onnx").read_bytes() == b"graph"
    assert (where / "onnx" / "model.onnx_data").read_bytes() == b"weights"
    assert sorted(p.name for p in (where / "onnx").iterdir()) == ["model.onnx", "model.onnx_data"]


def test_a_file_in_a_subdirectory_is_staged_flat_and_lands_in_it(
    nested: list[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A service download stages each file's bytes in the staging directory itself, named
    by the file's own name, so `onnx/model.onnx` needs no `onnx` directory there."""
    staging = tmp_path / "download"
    staging.mkdir()
    staged: list[str] = []

    def observe(url: str, timeout: float) -> io.BytesIO:
        staged.extend(p.name for p in staging.iterdir())
        return io.BytesIO(_NESTED[url.split("/r1/", 1)[1]])

    monkeypatch.setattr(local_models._OPENER, "open", observe)
    where = local_models.model_dir("toy", staging=staging)
    assert (where / "onnx" / "model.onnx").read_bytes() == b"graph"
    assert (where / "onnx" / "model.onnx_data").read_bytes() == b"weights"
    # One partial at each download: `.<name>.<random>.partial`.
    assert sorted(n.rsplit(".", 2)[0] for n in staged) == [
        ".model.onnx",
        ".model.onnx_data",
        ".tokenizer.json",
    ]
    assert all(n.endswith(".partial") for n in staged)
    assert not list(staging.iterdir())


def test_a_cut_off_download_leaves_nothing_in_the_subdirectory(
    nested: list[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class CutOff(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            raise ConnectionResetError("cut off")

    monkeypatch.setattr(local_models._OPENER, "open", lambda url, timeout: CutOff())
    with pytest.raises(ConnectionResetError):
        local_models.model_dir("toy")
    assert list((tmp_path / "toy" / "r1" / "onnx").iterdir()) == []


def test_a_changed_file_on_disk_is_refused(toy: list[str], tmp_path: Path) -> None:
    where = local_models.model_dir("toy")
    (where / "model.onnx").write_bytes(b"tampered")
    with pytest.raises(ModelFileMismatch, match="model.onnx"):
        local_models.model_dir("toy")


def test_a_checked_file_is_hashed_again_only_once_it_changed(
    toy: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rebuild builds its target embedder for each page it embeds: a model file of over
    a gigabyte is hashed once per process, not once per page. One replaced since, even by
    a file of the same size, is hashed again and refused."""
    hashed: list[str] = []
    sha256 = local_models._sha256

    def counted(path: Path) -> str:
        hashed.append(path.name)
        return sha256(path)

    monkeypatch.setattr(local_models, "_sha256", counted)
    monkeypatch.setattr(local_models, "_VERIFIED", {})
    where = local_models.model_dir("toy")  # fetched, its hash checked as it downloads
    local_models.model_dir("toy")
    assert hashed == []
    local_models._VERIFIED.clear()  # as in another process
    local_models.model_dir("toy")
    local_models.model_dir("toy")
    assert sorted(hashed) == ["model.onnx", "tokenizer.json"]
    swap = where / "swap"
    swap.write_bytes(b"WEIGHTS")  # the size of b"weights"
    swap.replace(where / "model.onnx")
    with pytest.raises(ModelFileMismatch, match="model.onnx"):
        local_models.model_dir("toy")
    assert sorted(hashed) == ["model.onnx", "model.onnx", "tokenizer.json"]


def test_on_windows_every_check_hashes_the_files(
    toy: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows reports the creation time as `st_ctime_ns`: a same-size rewrite with its
    mtime set back leaves the stat unchanged, so the stat is not trusted there."""
    hashed: list[str] = []
    sha256 = local_models._sha256

    def counted(path: Path) -> str:
        hashed.append(path.name)
        return sha256(path)

    monkeypatch.setattr(local_models, "_sha256", counted)
    monkeypatch.setattr(local_models, "_VERIFIED", {})
    local_models.model_dir("toy")  # fetched, its hash checked as it downloads
    monkeypatch.setattr(sys, "platform", "win32")
    local_models.model_dir("toy")
    local_models.model_dir("toy")
    assert sorted(hashed) == ["model.onnx", "model.onnx", "tokenizer.json", "tokenizer.json"]


def test_a_file_whose_change_time_is_whole_seconds_is_hashed_at_every_check(
    toy: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filesystem that keeps change times in whole seconds keeps them through a same-size
    rewrite within that second: fails when such a stat is trusted."""
    hashed: list[str] = []
    sha256 = local_models._sha256

    def counted(path: Path) -> str:
        hashed.append(path.name)
        return sha256(path)

    monkeypatch.setattr(local_models, "_sha256", counted)
    monkeypatch.setattr(local_models, "_VERIFIED", {})
    local_models.model_dir("toy")  # fetched, its hash checked as it downloads
    real = Path.stat

    def coarse(self: Path, **kwargs: Any) -> Any:
        st = real(self, **kwargs)
        fields = ("st_dev", "st_ino", "st_size", "st_mtime_ns", "st_mode")
        whole = st.st_ctime_ns - st.st_ctime_ns % 1_000_000_000
        return types.SimpleNamespace(**{f: getattr(st, f) for f in fields}, st_ctime_ns=whole)

    monkeypatch.setattr(Path, "stat", coarse)
    local_models.model_dir("toy")
    local_models.model_dir("toy")
    assert sorted(hashed) == ["model.onnx", "model.onnx", "tokenizer.json", "tokenizer.json"]


_TOKENIZER_BODY = {
    "model.onnx": b"weights",
    "config.json": json.dumps({"max_position_embeddings": 512}).encode(),
    "special_tokens_map.json": b"{}",
    "tokenizer.json": b"{}",
    "tokenizer_config.json": json.dumps({"model_max_length": 512}).encode(),
}


def _pinned(body: dict[str, bytes], limit: int = 512) -> PinnedModel:
    files = {name: hashlib.sha256(data).hexdigest() for name, data in body.items()}
    return PinnedModel(revision="r2", files=files, max_input_tokens=limit)


@pytest.fixture
def toy_tokenizer(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """A pinned toy model with tokenizer files; returns the file names fetched."""
    fetched: list[str] = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        name = url.rsplit("/", 1)[1]
        fetched.append(name)
        return io.BytesIO(_TOKENIZER_BODY[name])

    monkeypatch.setitem(PINNED, "toy", _pinned(_TOKENIZER_BODY))
    monkeypatch.setattr(local_models, "_source", lambda alias, family=None: "org/toy")
    monkeypatch.setattr(settings, "local_embedding_model_dir", str(tmp_path))
    monkeypatch.setattr(local_models._OPENER, "open", urlopen)
    return fetched


def test_every_pin_carries_the_tokenizer_files() -> None:
    """fastembed reads them beside the ONNX file, a reranker's as an embedder's."""
    pins = [*PINNED.values(), *PINNED_RERANKERS.values()]
    assert all(set(local_models.TOKENIZER_FILES) <= set(m.files) for m in pins)


def test_the_tokenizer_directory_fetches_only_the_tokenizer_files(
    toy_tokenizer: list[str], tmp_path: Path
) -> None:
    where = local_models.tokenizer_dir("toy")
    assert where == tmp_path / "toy" / "r2"
    assert sorted(toy_tokenizer) == sorted(local_models.TOKENIZER_FILES)
    assert not (where / "model.onnx").exists()


def test_the_stated_limit_is_the_least_the_files_state(tmp_path: Path) -> None:
    (tmp_path / "config.json").write_text(json.dumps({"max_position_embeddings": 512}))
    (tmp_path / "tokenizer_config.json").write_text(json.dumps({"model_max_length": 256}))
    assert local_models.stated_input_limit(tmp_path) == 256
    (tmp_path / "tokenizer_config.json").write_text(
        json.dumps({"model_max_length": 10**30, "max_length": 384})
    )
    assert local_models.stated_input_limit(tmp_path) == 384


def test_fetch_refuses_a_pin_above_what_its_files_state_and_takes_one_below(
    toy_tokenizer: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Above it, the runtime would cut an input silently; below it, Loom cuts first."""
    stated_256 = {
        **_TOKENIZER_BODY,
        "tokenizer_config.json": json.dumps({"model_max_length": 256}).encode(),
    }
    monkeypatch.setitem(
        _TOKENIZER_BODY, "tokenizer_config.json", stated_256["tokenizer_config.json"]
    )
    monkeypatch.setattr(local_models, "check_listing", lambda: None)
    monkeypatch.setitem(
        local_models._CHECKS, "fetch", (local_models.EMBEDDERS, lambda alias, where: None)
    )
    monkeypatch.setitem(PINNED, "toy", _pinned(stated_256, limit=512))
    with pytest.raises(
        ModelFileMismatch, match="local:toy pins max_input_tokens 512 above the 256"
    ):
        local_models.main(["fetch", "toy"])
    for limit in (256, 128):
        monkeypatch.setitem(PINNED, "toy", _pinned(stated_256, limit=limit))
        assert local_models.main(["fetch", "toy"]) == 0


_RERANKER_BODY = {**_TOKENIZER_BODY, "onnx/model.onnx": b"cross-encoder weights"}
del _RERANKER_BODY["model.onnx"]


@pytest.fixture
def toy_reranker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """A pinned toy reranker whose ONNX file sits in a directory; returns the paths fetched."""
    fetched: list[str] = []

    def urlopen(url: str, timeout: float) -> io.BytesIO:
        name = url.split("/resolve/r2/", 1)[1]
        fetched.append(name)
        return io.BytesIO(_RERANKER_BODY[name])

    monkeypatch.setitem(PINNED_RERANKERS, "toy", _pinned(_RERANKER_BODY))
    monkeypatch.setattr(local_models, "_source", lambda alias, family=None: "org/toy")
    monkeypatch.setattr(settings, "local_embedding_model_dir", str(tmp_path))
    monkeypatch.setattr(local_models._OPENER, "open", urlopen)
    return fetched


def test_a_rerankers_files_land_apart_from_the_embedders_with_their_directories(
    toy_reranker: list[str], tmp_path: Path
) -> None:
    where = local_models.model_dir("toy", RERANKERS)
    assert where == tmp_path / "rerank" / "toy" / "r2"
    assert "onnx/model.onnx" in toy_reranker
    assert (where / "onnx" / "model.onnx").read_bytes() == b"cross-encoder weights"
    assert not list((where / "onnx").glob(".*partial"))
    local_models.model_dir("toy", RERANKERS)
    assert len(toy_reranker) == len(_RERANKER_BODY)  # checked on disk, not fetched again


def test_fetch_reranker_checks_and_runs_each_reranker_named(
    toy_reranker: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    ran: list[str] = []
    monkeypatch.setattr(local_models, "check_listing", lambda: None)
    monkeypatch.setitem(
        local_models._CHECKS,
        "fetch-reranker",
        (RERANKERS, lambda alias, where: ran.append(alias)),
    )
    assert local_models.main(["fetch-reranker", "toy"]) == 0
    assert ran == ["toy"]
    assert capsys.readouterr().out.strip().endswith("rerank/toy/r2")


def test_fetch_reranker_refuses_an_alias_that_is_not_pinned(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(local_models, "check_listing", lambda: None)
    assert local_models.main(["fetch-reranker", "bge-small"]) == 2
    assert "jina-v1-tiny" in capsys.readouterr().err


def test_the_embedder_check_names_the_models_directory_as_the_librarys_cache(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Left to choose, fastembed makes a cache directory under the temporary directory,
    also for a model it only reads."""
    made: list[dict[str, str]] = []
    hf_id, dim = LOCAL_EMBEDDING_MODELS["bge-small"]

    class Embedding:
        def __init__(self, model_name: str, **paths: str) -> None:
            assert model_name == hf_id
            made.append(paths)

        def embed(self, texts: list[str]) -> list[list[float]]:
            return [[0.0] * dim for _ in texts]

    fastembed = types.ModuleType("fastembed")
    fastembed.TextEmbedding = Embedding  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", fastembed)
    local_models._embeds("bge-small", tmp_path)
    assert made == [{"specific_model_path": str(tmp_path), "cache_dir": str(tmp_path)}]


@pytest.mark.local_model
async def test_a_model_built_from_its_directory_leaves_no_cache_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """With the library itself, which settles its cache directory before it looks for the
    model's files: none is here, so each of the three loads fails after that."""
    if not fastembed_installed():
        why = "the local embedder's libraries are not installed (the local-embedder extra)"
        if os.environ.get("LOOM_TEST_REQUIRE_LOCAL_MODEL") == "1":
            pytest.fail(why)
        pytest.skip(why)
    from server.embedding import local_rerank
    from server.embedding.local import LocalEmbedder

    temporary, where = tmp_path / "tmp", tmp_path / "model"
    temporary.mkdir()
    where.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temporary))
    monkeypatch.delenv("FASTEMBED_CACHE_PATH", raising=False)
    monkeypatch.setattr(local_models, "model_dir", lambda alias, family=None: where)
    embedder = LocalEmbedder("local")
    monkeypatch.setattr(embedder, "_tokenizer", lambda: None)
    with pytest.raises(Exception, match="NO_SUCHFILE"):
        await embedder._ensure_loaded()
    with pytest.raises(Exception, match="NO_SUCHFILE"):
        local_rerank.load_model(sorted(PINNED_RERANKERS)[0], where, 1)
    with pytest.raises(Exception, match="NO_SUCHFILE"):
        local_models._embeds(sorted(PINNED)[0], where)
    assert list(temporary.iterdir()) == [] and list(where.iterdir()) == []


def test_fetch_reranker_refuses_a_pin_other_than_what_its_files_state(
    toy_reranker: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """fastembed cuts a reranker's pair at the stated limit, with no cut of Loom's first,
    so a pin below it would name a limit the model never runs at."""
    monkeypatch.setattr(local_models, "check_listing", lambda: None)
    monkeypatch.setitem(local_models._CHECKS, "fetch-reranker", (RERANKERS, lambda a, w: None))
    monkeypatch.setitem(PINNED_RERANKERS, "toy", _pinned(_RERANKER_BODY, limit=1024))
    with pytest.raises(
        ModelFileMismatch, match="builtin:local:toy pins max_input_tokens 1024 above"
    ):
        local_models.main(["fetch-reranker", "toy"])
    monkeypatch.setitem(PINNED_RERANKERS, "toy", _pinned(_RERANKER_BODY, limit=256))
    with pytest.raises(ModelFileMismatch, match="pins max_input_tokens 256; its files state 512"):
        local_models.main(["fetch-reranker", "toy"])
    monkeypatch.setitem(PINNED_RERANKERS, "toy", _pinned(_RERANKER_BODY, limit=512))
    assert local_models.main(["fetch-reranker", "toy"]) == 0


class _CrossEncoder:
    """Stands in for fastembed's TextCrossEncoder: records how it is built and the batch
    size of each call, and scores a passage 1 when it names the model file."""

    made: list[dict[str, object]] = []
    batch_sizes: list[int] = []

    def __init__(
        self, model_name: str, specific_model_path: str, cache_dir: str, threads: int
    ) -> None:
        _CrossEncoder.made.append(
            {
                "model_name": model_name,
                "path": specific_model_path,
                "cache": cache_dir,
                "threads": threads,
            }
        )

    def rerank(self, query: str, documents: list[str], batch_size: int = 64) -> list[float]:
        _CrossEncoder.batch_sizes.append(batch_size)
        return [float("model file" in d) for d in documents]


@pytest.mark.parametrize(("threads", "batch"), [(4, 1), (8, 4)])
def test_fetch_reranker_scores_as_a_server_on_the_hosts_threads(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, threads: int, batch: int
) -> None:
    """Built on the host's ONNX threads and scored in the batches a server on as many
    threads runs (`local_rerank.batch_for`): a pair at a time on four, four on eight."""
    cross = types.ModuleType("fastembed.rerank.cross_encoder")
    cross.TextCrossEncoder = _CrossEncoder  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", types.ModuleType("fastembed"))
    monkeypatch.setitem(sys.modules, "fastembed.rerank", types.ModuleType("fastembed.rerank"))
    monkeypatch.setitem(sys.modules, "fastembed.rerank.cross_encoder", cross)
    monkeypatch.setattr("server.embedding.local.onnx_threads", lambda: threads)
    monkeypatch.setattr(_CrossEncoder, "made", [])
    monkeypatch.setattr(_CrossEncoder, "batch_sizes", [])
    local_models._reranks("jina-v1-tiny", tmp_path)
    assert _CrossEncoder.made == [
        {
            "model_name": LOCAL_RERANK_MODELS["jina-v1-tiny"],
            "path": str(tmp_path),
            "cache": str(tmp_path),
            "threads": threads,
        }
    ]
    assert _CrossEncoder.batch_sizes == [batch]


class _Pooling(enum.StrEnum):
    CLS = "CLS"
    MEAN = "MEAN"
    LAST_TOKEN = "LAST_TOKEN"


@dataclass(frozen=True)
class _Source:
    hf: str


@pytest.fixture
def listing_stub(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """A stub fastembed whose registry is the returned list, as `add_custom_model` and
    `list_supported_models` keep it: a name it holds already is refused."""
    registry: list[dict[str, Any]] = []

    class TextEmbedding:
        @staticmethod
        def list_supported_models() -> list[dict[str, Any]]:
            return [dict(m) for m in registry]

        @staticmethod
        def add_custom_model(**kwargs: Any) -> None:
            if any(m["model"].lower() == kwargs["model"].lower() for m in registry):
                raise ValueError(f"Model {kwargs['model']} is already registered")
            registry.append(
                {
                    **kwargs,
                    "sources": {"hf": kwargs["sources"].hf},
                    "additional_files": [],
                }
            )

    fastembed = types.ModuleType("fastembed")
    fastembed.TextEmbedding = TextEmbedding  # type: ignore[attr-defined]
    described = types.ModuleType("fastembed.common.model_description")
    described.ModelSource = _Source  # type: ignore[attr-defined]
    described.PoolingType = _Pooling  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", fastembed)
    monkeypatch.setitem(sys.modules, "fastembed.common", types.ModuleType("fastembed.common"))
    monkeypatch.setitem(sys.modules, "fastembed.common.model_description", described)
    monkeypatch.setattr(local_models, "_REGISTERED", set())
    return registry


def test_a_model_fastembed_does_not_list_is_registered_once_from_its_pin(
    listing_stub: list[dict[str, Any]],
) -> None:
    threads = [
        threading.Thread(target=local_models.register, args=("arctic-m-v2",)) for _ in range(4)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    local_models.register("arctic-m-v2")
    (registered,) = listing_stub
    assert registered["model"] == LOCAL_EMBEDDING_MODELS["arctic-m-v2"][0] == "loom/arctic-m-v2"
    assert registered["dim"] == 768 and registered["normalization"] is True
    assert registered["pooling"] is _Pooling.CLS
    assert registered["model_file"] == "onnx/model.onnx" in PINNED["arctic-m-v2"].files
    assert local_models._source("arctic-m-v2") == "Snowflake/snowflake-arctic-embed-m-v2.0"


def test_a_listed_model_registers_nothing(listing_stub: list[dict[str, Any]]) -> None:
    for alias in ("bge-small", "qwen3-0.6b"):
        local_models.register(alias)
    assert listing_stub == []


def test_a_registered_model_is_loaded_by_loom_s_name_even_once_fastembed_lists_its_repository(
    listing_stub: list[dict[str, Any]],
) -> None:
    """fastembed's own description of the repository could load other files or pool
    another way than the pin was measured with; the name loaded is never that one."""
    source = PINNED["arctic-m-v2"].listing.source  # type: ignore[union-attr]
    listing_stub.append(
        {"model": source, "model_file": "onnx/model_int8.onnx", "pooling": _Pooling.MEAN}
    )
    local_models.register("arctic-m-v2")
    described = local_models._described("arctic-m-v2")
    assert described["model"] == "loom/arctic-m-v2"
    assert (described["model_file"], described["pooling"]) == ("onnx/model.onnx", _Pooling.CLS)


def test_a_model_loom_registers_has_a_name_no_repository_has() -> None:
    for alias, model in PINNED.items():
        if model.listing is not None:
            assert LOCAL_EMBEDDING_MODELS[alias][0] == f"loom/{alias}" != model.listing.source


def test_only_a_model_fastembed_does_not_list_carries_a_listing() -> None:
    assert {alias for alias, m in PINNED.items() if m.listing} == {"arctic-m-v2"}
    assert PINNED["arctic-m-v2"].listing == Listing(
        source="Snowflake/snowflake-arctic-embed-m-v2.0",
        model_file="onnx/model.onnx",
        pooling="CLS",
    )
