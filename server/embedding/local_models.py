"""The files of each local embedding model and local reranker, pinned to one Hugging Face
revision of the export fastembed downloads for it and checked by sha256, so every install
of a release embeds and reranks with the same weights.

`model_dir` returns a model's checked directory, fetching what is missing at the
pinned revision; `tokenizer_dir` checks and fetches only an embedder's tokenizer files.
The image fetches the default embedding model and the default reranker at build time
(`python -m server.embedding.local_models fetch bge-small` and `fetch-reranker
jina-v1-tiny`), so a server started with no network still has them; a file whose hash does
not match is refused, never loaded, and a pinned input limit above what its tokenizer
files state fails the build, as does a reranker's below it. Any other alias is fetched on
first use, or ahead of it with `fetch <alias>` or `fetch-reranker <alias>` (a server with
no network).

A model fastembed does not list is registered with it from its pin (`register`), once per
process, before anything reads its description or loads it, under a name of Loom's own
(`LOCAL_EMBEDDING_MODELS`) that no fastembed release lists.
"""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from server.core import gcra, hosts
from server.core.errors import EgressRefused
from server.settings import settings
from server.settings.catalog import LOCAL_EMBEDDING_MODELS, LOCAL_RERANK_MODELS, url_host


@dataclass(frozen=True)
class Listing:
    """How fastembed loads a model it does not list (`TextEmbedding.add_custom_model`,
    with its vectors normalised)."""

    # The Hugging Face repository the model's files are fetched from.
    source: str
    # The ONNX file, by its name in that repository.
    model_file: str
    # How the model's token outputs become one vector.
    pooling: Literal["CLS", "MEAN"]


@dataclass(frozen=True)
class Footprint:
    """The memory to count for a process embedding with a model, in bytes, from a measured one."""

    # The process with the model loaded, plus what it grows by while it embeds, its
    # streams aside.
    loaded: int
    # What each one-thread stream adds while it embeds a text at the input limit.
    stream: int


@dataclass(frozen=True)
class PinnedModel:
    # The revision of the export fastembed downloads for the model (`_source`).
    revision: str
    # file name, relative to the revision's directory -> sha256
    files: dict[str, str]
    # The most tokens one input may hold, special tokens included: at most the length its
    # files state the runtime truncates at (`stated_input_limit`), which `fetch` checks. An
    # embedder's pin below it says why beside it; a reranker's is that length
    # (`Family.pin_below_stated`).
    max_input_tokens: int
    # Put before a query (`LocalEmbedder.embed`), never before a document, as the model's
    # card prescribes; "" for a model that embeds both alike.
    query_prefix: str = ""
    # Set only for a model fastembed does not list (`register`).
    listing: Listing | None = None
    # The most padded tokens one inference may hold (its texts times its longest text's
    # tokens), for a model whose activations would otherwise outgrow a server's memory:
    # `LocalEmbedder` splits a batch to fit and runs one such inference at a time. None:
    # a batch is `local_embedding_batch_size` texts, whatever their length.
    max_batch_tokens: int | None = None
    # The query lane, with `max_batch_tokens`: the most tokens, its prefix counted, a query
    # (`embed`) may hold to run on a thread of its own beside the one inference at a time
    # the budget allows. Every leg of a search cuts its query to them first
    # (`LocalEmbedder.fit_search`, through `bound.fit_search_query`), so it waits for no
    # document and a long one searches by its head. Any other caller's query is cut to
    # `max_input_tokens`, and one past the lane takes its turn with the documents. At most
    # `max_input_tokens`. None: no lane, and every query of a budgeted model takes that turn.
    query_lane_tokens: int | None = None
    # The memory to count for a process embedding with the model, from a measured one, for
    # a model on one-thread streams whose process outgrows the GiB `loom code backfill`
    # counts for each worker it sizes (`code_backfill_workers.sized`). None: it fits that
    # GiB, its streams included, or it has a token budget, and a sized run of it has one
    # worker whatever it holds. Sizing only: how a process runs the model's batches is
    # `serial_batches`.
    footprint: Footprint | None = None
    # Whether a process runs the model's document batches one at a time, each on every
    # thread it has (`LocalEmbedder`), outside the backfill's one-thread streams: for a
    # model whose batch of long texts holds its activations beside a large loaded model.
    # A token budget runs its inferences one at a time already.
    serial_batches: bool = False


# The files the tokenizer is read from: enough to count an input's tokens without the
# weights.
TOKENIZER_FILES = (
    "config.json",
    "special_tokens_map.json",
    "tokenizer.json",
    "tokenizer_config.json",
)


# Each alias of LOOM_EMBEDDING_MODEL=local:<alias> (`LOCAL_EMBEDDING_MODELS`). The
# tokenizer files are what fastembed reads beside the ONNX model. A new revision, file or
# query prefix is a new embedding space: it lands as a new alias, never as an edit to a
# pin here.
PINNED: dict[str, PinnedModel] = {
    "bge-small": PinnedModel(
        revision="aa8f8b060edb00e03bfdd08813a2949946c8ba55",
        files={
            "model_optimized.onnx": (
                "51f1bd0addd6e859e42c2c8021a5e5461385bb676a649f4b269aa445449f2431"
            ),
            "config.json": "13582bcf2effc85b7bf3d3f5532e686bc1c9ce86bb009d10f0ec33cbe92299dd",
            "special_tokens_map.json": (
                "5d5b662e421ea9fac075174bb0688ee0d9431699900b90662acd44b2a350503a"
            ),
            "tokenizer.json": "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            "tokenizer_config.json": (
                "0b29c7bfc889e53b36d9dd3e686dd4300f6525110eaa98c76a5dafceb2029f53"
            ),
        },
        max_input_tokens=512,
    ),
    "bge-base": PinnedModel(
        revision="199291fdd1aa89faf9c20b722dc72ad5e17aa0d0",
        files={
            "model_optimized.onnx": (
                "4e556722bc4f65716c544c8a931f1e90fb3f866e5741fd93a96f051d673339c7"
            ),
            "config.json": "86f84a5285de7f1ee673f712387219ef1e261ec27dcd870e793a80f9da1aaa3b",
            "special_tokens_map.json": (
                "5d5b662e421ea9fac075174bb0688ee0d9431699900b90662acd44b2a350503a"
            ),
            "tokenizer.json": "d241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66",
            "tokenizer_config.json": (
                "0b29c7bfc889e53b36d9dd3e686dd4300f6525110eaa98c76a5dafceb2029f53"
            ),
        },
        max_input_tokens=512,
    ),
    "minilm": PinnedModel(
        revision="d13954661f83248295ba75c1ed411eef3b7b936e",
        files={
            "model.onnx": "bbd7b466f6d58e646fdc2bd5fd67b2f5e93c0b687011bd4548c420f7bd46f0c5",
            "config.json": "1b4d8e2a3988377ed8b519a31d8d31025a25f1c5f8606998e8014111438efcd7",
            "special_tokens_map.json": (
                "5d5b662e421ea9fac075174bb0688ee0d9431699900b90662acd44b2a350503a"
            ),
            "tokenizer.json": "851ca67100d372ca3ae031a6abd168f53489eebfd7d89523f35c5c9b4d372c3c",
            "tokenizer_config.json": (
                "abda01c8c14c5151ae498aceb30db406d6b91242c394fd88d3b6fd5a63a101e6"
            ),
        },
        max_input_tokens=256,
    ),
    # The int8 file of the ONNX export fastembed downloads for it: weights quantized
    # alone, so a text's vector is the same whatever batch it is in.
    "qwen3-0.6b": PinnedModel(
        revision="af95f2c416ffe9379369ad64f9113e865db6112c",
        files={
            "onnx/model_quantized.onnx": (
                "b39d0623bfc7d2dfc2dcc0d32152c5c5b8d61e9e74679e8222dcce5cf32486b9"
            ),
            "config.json": "da2b52e46d1469b9f6ff3a45e2bec36b2bb667de5ea9dd5a076e8bfe3b30cc05",
            "special_tokens_map.json": (
                "76862e765266b85aa9459767e33cbaf13970f327a0e88d1c65846c2ddd3a1ecd"
            ),
            "tokenizer.json": "def76fb086971c7867b829c23a26261e38d9d74e02139253b38aeb9df8b4b50a",
            "tokenizer_config.json": (
                "1c45aaa97b2bec1d2e1ab0df53e1b2ed2f9568b871b25ca56095c0b83a5d4e93"
            ),
        },
        # Its files state 32768. Attention memory grows with the square of the input:
        # one text of 8192 tokens holds about 11 GB of activations on a CPU, so a longer
        # input is cut to 2048 instead (the deployment guide sizes a process for it).
        max_input_tokens=2048,
        # The model card's default retrieval instruction: one newline, no space after
        # "Query:".
        query_prefix=(
            "Instruct: Given a web search query, retrieve relevant passages that answer "
            "the query\nQuery:"
        ),
        # One text at the input limit per inference, so a batch holds no more
        # activations than that one text.
        max_batch_tokens=2048,
        # The longest query timed to answer beside a document at the input limit inside
        # the bound a search gives each try at its vector (`memory_search_embed_bound_s`).
        # Activations grow with the input and its square, so it holds a small share of the
        # budget's.
        query_lane_tokens=96,
    ),
    # The fp32 file: the repository's int8 and uint8 files quantize activations per
    # batch, so a text's vector would depend on the texts embedded beside it.
    "arctic-m-v2": PinnedModel(
        revision="95c2741480856aa9666782eb4afe11959938017f",
        files={
            "onnx/model.onnx": "c0c53d7f49a2db60761b92b7bbf5be87a7b3cf5d92dbbd7f1b5028bd5a40aa39",
            "config.json": "2e0b386e7a826903b06c301f8d4dde2ac6279f7ccd3ea11f3911019a1ee0bc05",
            "special_tokens_map.json": (
                "8c785abebea9ae3257b61681b4e6fd8365ceafde980c21970d001e834cf10835"
            ),
            "tokenizer.json": "f1cc44ad7faaeec47241864835473fd5403f2da94673f3f764a77ebcb0a803ec",
            "tokenizer_config.json": (
                "6f00514620aff01ba8b7291b2394e98daca5be264cb743805232d9ae27494b2a"
            ),
        },
        max_input_tokens=512,
        query_prefix="query: ",
        # Measured in a backfill worker process on Arm, the process this sizes: 2.09 GB
        # once loaded and up to 3.10 GB with 8 one-thread streams embedding 512-token
        # chunks, about 106 MB a stream. A bare process holds about 2.0 GB loaded, on x86
        # as on Arm, and its streams add 82 to 88 MB each. So a stream counts 110 MB, and
        # the load that peak less 8 such streams, rounded up.
        footprint=Footprint(loaded=2_250_000_000, stream=110_000_000),
        # A batch of 16 texts near the input limit holds over a gigabyte of activations
        # beside the model.
        serial_batches=True,
        listing=Listing(
            source="Snowflake/snowflake-arctic-embed-m-v2.0",
            model_file="onnx/model.onnx",
            pooling="CLS",
        ),
    ),
}

# Each alias of the rerank choice `builtin:local:<alias>` (`LOCAL_RERANK_MODELS`), pinned
# as the embedders are; a new revision lands as a new alias. A reranker is pinned only when
# its card's license allows redistribution and commercial use and the card names no training
# data whose terms forbid commercial use, such as MS MARCO, whose terms allow non-commercial
# research only.
PINNED_RERANKERS: dict[str, PinnedModel] = {
    "jina-v1-tiny": PinnedModel(
        revision="aca45de6945b5dc6399abcd2a9c55ded5dc9111f",
        files={
            "onnx/model.onnx": "e0e743251c7566e2b1e4f5ad091c681a700d7d7a3d85541ea56ca3acf43d1afa",
            "config.json": "dc70646aa6c9e75e3c513cc9c037f35ad54308001c3961d45c0f69749bcfb022",
            "special_tokens_map.json": (
                "06e405a36dfe4b9604f484f6a1e619af1a7f7d09e34a8555eb0b77b66318067f"
            ),
            "tokenizer.json": "0046da43cc8c424b317f56b092b0512aaaa65c4f925d2f16af9d9eeb4d0ef902",
            "tokenizer_config.json": (
                "d291c6652d96d56ffdbcf1ea19d9bae5ed79003f7648c627e725a619227ce8fa"
            ),
        },
        max_input_tokens=512,
    ),
    "jina-v1-turbo": PinnedModel(
        revision="b8c14f4e723d9e0aab4732a7b7b93741eeeb77c2",
        files={
            "onnx/model.onnx": "c1296c66c119de645fa9cdee536d8637740efe85224cfa270281e50f213aa565",
            "config.json": "e050ff6a15ae9295e84882fa0e98051bd8754856cd5201395ebf00ce9f2d609b",
            "special_tokens_map.json": (
                "06e405a36dfe4b9604f484f6a1e619af1a7f7d09e34a8555eb0b77b66318067f"
            ),
            "tokenizer.json": "0046da43cc8c424b317f56b092b0512aaaa65c4f925d2f16af9d9eeb4d0ef902",
            "tokenizer_config.json": (
                "d291c6652d96d56ffdbcf1ea19d9bae5ed79003f7648c627e725a619227ce8fa"
            ),
        },
        max_input_tokens=512,
    ),
}


def _embedder_listing() -> list[dict[str, Any]]:
    from fastembed import TextEmbedding

    listed: list[dict[str, Any]] = TextEmbedding.list_supported_models()
    return listed


def _reranker_listing() -> list[dict[str, Any]]:
    from fastembed.rerank.cross_encoder import TextCrossEncoder

    listed: list[dict[str, Any]] = TextCrossEncoder.list_supported_models()
    return listed


@dataclass(frozen=True)
class Family:
    """One kind of local model: its pins, fastembed's name for each alias, the fastembed
    listing that describes them, where under LOOM_LOCAL_EMBEDDING_MODEL_DIR their files
    live, and whether a pin may sit below the input limit its files state."""

    label: str
    pins: dict[str, PinnedModel]
    names: Mapping[str, str]
    listing: Callable[[], list[dict[str, Any]]]
    subdir: str
    # Whether `check_input_limit` takes a pin below the stated limit: Loom cuts an
    # embedder's input to its pin first (`LocalEmbedder`), while fastembed cuts a
    # reranker's pair at the stated limit, which its pin must then be.
    pin_below_stated: bool = False


# Embedders keep the top of the directory, as the image lays it out (`/models/<alias>`).
EMBEDDERS = Family(
    "local",
    PINNED,
    {alias: model for alias, (model, _) in LOCAL_EMBEDDING_MODELS.items()},
    _embedder_listing,
    "",
    pin_below_stated=True,
)
RERANKERS = Family(
    "builtin:local", PINNED_RERANKERS, LOCAL_RERANK_MODELS, _reranker_listing, "rerank"
)
FAMILIES = (EMBEDDERS, RERANKERS)


_DOWNLOAD_TIMEOUT_S = 120  # not a setting: bounds one read of a stalled download
# not a setting: the requests for one file a busy host may answer 429 or 503 (image builds
# share addresses)
_FETCH_ATTEMPTS = 3
_RETRY_PAUSE_MAX_S = 10.0  # not a setting: the longest pause between those requests


class _EgressChecked(urllib.request.BaseHandler):
    """Runs the outbound host check on each request the download sends, the first and
    each redirect's: a `resolve/` URL redirects to a file host on another domain."""

    def https_request(self, req: urllib.request.Request) -> urllib.request.Request:
        if refused := hosts.egress_check(url_host(req.full_url)):
            raise EgressRefused(refused)
        return req

    http_request = https_request


_OPENER = urllib.request.build_opener(_EgressChecked)


def _open(url: str) -> Any:
    """`url`'s response, asked for again after a 429 or 503, `_FETCH_ATTEMPTS` requests in
    all: after its Retry-After (`gcra.parse_headers`), at most `_RETRY_PAUSE_MAX_S`, else 1 s
    and then 2 s. Any other error is raised at once."""
    attempt = 1
    while True:
        try:
            return _OPENER.open(url, timeout=_DOWNLOAD_TIMEOUT_S)
        except urllib.error.HTTPError as e:
            if e.code not in (429, 503) or attempt >= _FETCH_ATTEMPTS:
                raise
            headers = dict(e.headers.items()) if e.headers is not None else {}
            told = gcra.parse_headers(e.code, headers, now=time.time()).retry_after_s
            e.close()
        time.sleep(min(_RETRY_PAUSE_MAX_S, told if told is not None else 2.0 ** (attempt - 1)))
        attempt += 1


class ModelFileMismatch(RuntimeError):
    """A model file is not the pinned one, or is missing from the pins."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


# The aliases this process registered with fastembed (`register`).
_REGISTERED: set[str] = set()
_REGISTERING = threading.Lock()


def register(alias: str) -> None:
    """Registers embedder `alias`'s model with fastembed from its pin's `listing`, once per
    process; nothing for a model fastembed lists itself. The name it registers is
    Loom's (`loom/<alias>`), so fastembed's own description of the repository, which
    could load other files or pool another way than the pin was measured with, is never
    the one loaded."""
    listing = PINNED[alias].listing
    if listing is None:
        return
    with _REGISTERING:
        if alias in _REGISTERED:
            return
        from fastembed import TextEmbedding
        from fastembed.common.model_description import ModelSource, PoolingType

        name, dim = LOCAL_EMBEDDING_MODELS[alias]
        TextEmbedding.add_custom_model(
            model=name,
            pooling=PoolingType(listing.pooling),
            normalization=True,
            sources=ModelSource(hf=listing.source),
            dim=dim,
            model_file=listing.model_file,
        )
        _REGISTERED.add(alias)


def _described(alias: str, family: Family = EMBEDDERS) -> dict[str, Any]:
    """fastembed's description of the alias's model: its source and its files. An
    embedder fastembed does not list is registered first (`register`)."""
    if family is EMBEDDERS:
        register(alias)
    model = family.names[alias]
    for described in family.listing():
        if described["model"] == model:
            return described
    raise LookupError(f"fastembed does not list {model} ({family.label}:{alias})")


def _source(alias: str, family: Family = EMBEDDERS) -> str:
    """The Hugging Face repository fastembed downloads the alias's model from."""
    return str(_described(alias, family)["sources"]["hf"])


def check_listing() -> None:
    """Every alias's pins, embedders' and rerankers', name the model files fastembed's
    description lists for it (its ONNX file and the files beside it), so an upgrade that
    changes those fails the image build. The tokenizer files are checked by `fetch`
    loading the model."""
    for family in FAMILIES:
        for alias, model in family.pins.items():
            described = _described(alias, family)
            needed = {described["model_file"], *described["additional_files"]}
            if not needed <= set(model.files):
                missing = sorted(needed - set(model.files))
                raise ModelFileMismatch(f"{family.label}:{alias} pins no {missing}")


def _fetch(repo: str, model: PinnedModel, name: str, dest: Path, staging: Path | None) -> None:
    """Download one file at the pinned revision; it lands only once its hash matches. A
    name may hold a directory (`onnx/model.onnx`), made as needed. Its URL and each
    redirect's pass the outbound host check first (`_EgressChecked`); a busy host's 429 or
    503 is asked again (`_open`)."""
    url = f"https://huggingface.co/{repo}/resolve/{model.revision}/{name}"
    digest = hashlib.sha256()
    dest.parent.mkdir(parents=True, exist_ok=True)
    # Named so a fetch killed mid-download leaves a file plainly not the model.
    tmp = tempfile.NamedTemporaryFile(
        dir=staging or dest.parent, prefix=f".{dest.name}.", suffix=".partial", delete=False
    )
    partial = Path(tmp.name)
    try:
        with tmp, _open(url) as resp:
            for block in iter(lambda: resp.read(1 << 20), b""):
                digest.update(block)
                tmp.write(block)
        if digest.hexdigest() != model.files[name]:
            raise ModelFileMismatch(f"{url} is not the pinned file (sha256 differs)")
        partial.chmod(0o644)  # a temp file is the owner's alone
        partial.replace(dest)
    except BaseException:
        # Windows needs the file closed before it can be removed.
        partial.unlink(missing_ok=True)
        raise


def pinned_dir(alias: str, family: Family = EMBEDDERS) -> Path:
    """Where `alias`'s files are kept: its pinned revision's directory under
    `local_embedding_model_dir` (in `family`'s subdirectory), checked or not."""
    root = Path(settings.local_embedding_model_dir).expanduser() / family.subdir
    return root / alias / family.pins[alias].revision


# (file, its pinned sha256) -> the file's stat (`_stat`) when this process last found it
# pinned. A rebuild builds its target embedder for each page it embeds, and hashing a
# model file of over a gigabyte for each page costs seconds. A file written or replaced
# since has another change time or inode, and is hashed again. Not trusted on Windows,
# where every check hashes: `st_ctime_ns` there is the creation time, which a write does
# not move, so a same-size rewrite with its mtime set back leaves the stat unchanged.
_VERIFIED: dict[tuple[Path, str], tuple[int, ...]] = {}


def _stat(path: Path) -> tuple[int, ...]:
    """What changes whenever a file's bytes do, on POSIX: a write moves `st_ctime_ns`,
    which `os.utime` cannot set back, and a replacement is another inode. Not on Windows,
    where `st_ctime_ns` is the creation time."""
    st = path.stat()
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _checked(
    alias: str, names: Iterable[str], family: Family = EMBEDDERS, staging: Path | None = None
) -> Path:
    """The directory of `alias`'s files with `names` checked, fetching any that are missing.
    Raises ModelFileMismatch for a file, on disk or fetched, that is not the pinned one. A
    file this process checked is hashed again only once it changed (`_VERIFIED`), and on
    Windows at every check."""
    model = family.pins[alias]
    where = pinned_dir(alias, family)
    where.mkdir(parents=True, exist_ok=True)
    for name in names:
        path, pinned = where / name, model.files[name]
        if not path.exists():
            # lands only once its hash matches
            _fetch(_source(alias, family), model, name, path, staging)
            _VERIFIED[path, pinned] = _stat(path)
            continue
        seen = _stat(path)  # before the hash: a write during it moves the change time
        if sys.platform != "win32" and _VERIFIED.get((path, pinned)) == seen:
            continue
        if _sha256(path) != pinned:
            raise ModelFileMismatch(f"{path} is not the pinned file of {alias} (sha256 differs)")
        _VERIFIED[path, pinned] = seen
    return where


def model_dir(alias: str, family: Family = EMBEDDERS, *, staging: Path | None = None) -> Path:
    """The checked directory of every one of `alias`'s files."""
    return _checked(alias, family.pins[alias].files, family, staging)


def tokenizer_dir(alias: str) -> Path:
    """The checked directory of embedder `alias`'s tokenizer files (`TOKENIZER_FILES`)."""
    return _checked(alias, TOKENIZER_FILES)


def stated_input_limit(where: Path) -> int:
    """The input length the files in `where` state, the one the runtime truncates at: the
    least of the tokenizer's `model_max_length` and `max_length` and the model's
    `max_position_embeddings`, of those present."""
    tokenizer = json.loads((where / "tokenizer_config.json").read_text())
    config = json.loads((where / "config.json").read_text())
    stated = [
        *(tokenizer[k] for k in ("model_max_length", "max_length") if k in tokenizer),
        *(config[k] for k in ("max_position_embeddings",) if k in config),
    ]
    return min(int(n) for n in stated)


def check_input_limit(alias: str, where: Path, family: Family = EMBEDDERS) -> None:
    """Raises ModelFileMismatch when `alias`'s pinned input limit is above what its files
    state: the runtime would cut an input that long silently. A lower pin is taken for a
    family that cuts its inputs first (`Family.pin_below_stated`), and refused for any
    other, whose runtime cuts at the stated limit."""
    pinned, read = family.pins[alias].max_input_tokens, stated_input_limit(where)
    if pinned > read:
        raise ModelFileMismatch(
            f"{family.label}:{alias} pins max_input_tokens {pinned} above the {read} its "
            "files state: the runtime would cut an input silently"
        )
    if pinned < read and not family.pin_below_stated:
        raise ModelFileMismatch(
            f"{family.label}:{alias} pins max_input_tokens {pinned}; its files state {read}"
        )


def _embeds(alias: str, where: Path) -> None:
    """Load the files in `where` as the server does, registering a model fastembed does
    not list first, and embed one sentence."""
    from fastembed import TextEmbedding

    register(alias)
    name, dim = LOCAL_EMBEDDING_MODELS[alias]
    # The cache directory is named as in `local.LocalEmbedder`.
    model = TextEmbedding(model_name=name, specific_model_path=str(where), cache_dir=str(where))
    (vector,) = list(model.embed(["The image carries this model."]))
    if len(vector) != dim:
        raise ModelFileMismatch(f"local:{alias} embeds {len(vector)} dimensions, not {dim}")


def _reranks(alias: str, where: Path) -> None:
    """Load the files in `where` and score two passages through the server's own calls,
    as a server on this host's thread count would (the image build runs it on the build
    host's, not a pod's); the one that answers the query must score first."""
    # imported here: the reranker imports this module
    from server.embedding import local_rerank
    from server.embedding.local import onnx_threads

    threads = onnx_threads()
    model = local_rerank.load_model(alias, where, threads)
    query = "Which file does the image carry?"
    answer, other = "The image carries this model file.", "Rain is forecast for Tuesday."
    batch = local_rerank.batch_for(threads)
    scores = local_rerank.score(model, query, [other, answer], batch)
    if len(scores) != 2 or not scores[1] > scores[0]:
        raise ModelFileMismatch(f"builtin:local:{alias} does not rank the answer first: {scores}")


_CHECKS: dict[str, tuple[Family, Callable[[str, Path], None]]] = {
    "fetch": (EMBEDDERS, _embeds),
    "fetch-reranker": (RERANKERS, _reranks),
}


def main(argv: list[str], *, staging: Path | None = None) -> int:
    """`fetch <alias>...` (embedders) or `fetch-reranker <alias>...` (rerankers): check every
    alias's pins against fastembed, then fetch, check and load each model named, check its
    pinned input limit against its files and run it once, as the image build does."""
    if len(argv) < 2 or argv[0] not in _CHECKS:
        print(
            "usage: python -m server.embedding.local_models fetch|fetch-reranker <alias>...",
            file=sys.stderr,
        )
        return 2
    family, runs = _CHECKS[argv[0]]
    check_listing()
    for alias in argv[1:]:
        if alias not in family.pins:
            print(f"unknown {family.label} alias {alias!r}: {sorted(family.pins)}", file=sys.stderr)
            return 2
        where = model_dir(alias, family, staging=staging)
        check_input_limit(alias, where, family)
        runs(alias, where)
        print(where)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
