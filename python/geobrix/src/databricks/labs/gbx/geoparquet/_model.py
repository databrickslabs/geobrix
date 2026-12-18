"""The facts GeoBrix reads from one Parquet footer: the schema tree, key-values, `geo`, Spark's row metadata and the
column-chunk statistics (codec, min / max, geospatial statistics)."""

import json
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from databricks.labs.gbx.geoparquet import _footer as F

SPARK_ROW_METADATA = "org.apache.spark.sql.parquet.row.metadata"


@dataclass(frozen=True)
class SchemaNode:
    name: str
    physical: Optional[int]  # PHYS code; None for a group
    repetition: int  # 0 REQUIRED, 1 OPTIONAL, 2 REPEATED
    converted: Optional[int]
    logical: Optional[Tuple[int, object]]  # (LogicalType union field id, its struct)
    type_length: Optional[int]
    scale: Optional[int]
    precision: Optional[int]
    children: Tuple["SchemaNode", ...] = ()

    @property
    def is_group(self) -> bool:
        return self.physical is None


@dataclass(frozen=True)
class ChunkFacts:
    path: Tuple[str, ...]
    codec: str
    num_values: int
    stats_min: Optional[bytes]
    stats_max: Optional[bytes]
    geo_bbox: Optional[Tuple[float, float, float, float]]  # xmin, ymin, xmax, ymax
    geo_types: Tuple[int, ...]


@dataclass(frozen=True)
class FooterFacts:
    path: str
    num_rows: int
    root: SchemaNode
    kv: Dict[str, Optional[str]]
    geo: Optional[dict]
    geo_error: Optional[str]
    row_metadata: Optional[dict]
    chunks: Tuple[ChunkFacts, ...]

    @property
    def top_level(self) -> Tuple[SchemaNode, ...]:
        return self.root.children

    def chunks_of(self, *path: str) -> List[ChunkFacts]:
        return [c for c in self.chunks if c.path == tuple(path)]


def _text(v) -> Optional[str]:
    if v is None:
        return None
    return v.decode("utf-8", errors="replace") if isinstance(v, bytes) else str(v)


def _tree(elements) -> SchemaNode:
    pos = 0

    def node() -> SchemaNode:
        nonlocal pos
        if pos >= len(elements):
            raise F.FooterError("the schema lists more children than elements")
        se = elements[pos]
        pos += 1
        kids = tuple(node() for _ in range(se.get(5) or 0))
        lt = se.get(10)
        if lt is not None and lt.fields and not isinstance(lt.fields[0][2], F.TStruct):
            raise F.FooterError(
                f"the logical type of {_text(se.get(4))!r} is no struct"
            )
        logical = (
            (lt.fields[0][0], lt.fields[0][2]) if lt is not None and lt.fields else None
        )
        return SchemaNode(
            _text(se.get(4)) or "",
            se.get(1),
            se.get(3) or 0,
            se.get(6),
            logical,
            se.get(2),
            se.get(7),
            se.get(8),
            kids,
        )

    root = node()
    if pos != len(elements):
        raise F.FooterError("the schema holds more elements than its tree uses")
    return root


def _geo_bbox(gs) -> Optional[Tuple[float, float, float, float]]:
    bb = gs.get(1) if gs is not None else None
    if bb is None:
        return None
    return (
        bb.get(1),
        bb.get(3),
        bb.get(2),
        bb.get(4),
    )  # thrift: 1 xmin, 2 xmax, 3 ymin, 4 ymax


def _chunks(fmd) -> Tuple[ChunkFacts, ...]:
    out = []
    for rg in fmd.get(4).items if fmd.get(4) else []:
        # A row group without columns, or a chunk without its metadata or path, adds no facts: skip it.
        for cc in rg.get(1).items if rg.get(1) else []:
            md = cc.get(3)
            if md is None or md.get(3) is None:
                continue
            st = md.get(12)
            gs = md.get(17)
            out.append(
                ChunkFacts(
                    tuple(_text(p) for p in md.get(3).items),
                    F.CODEC.get(md.get(4), str(md.get(4))),
                    md.get(5) or 0,
                    (
                        None
                        if st is None
                        else (st.get(6) if st.get(6) is not None else st.get(2))
                    ),
                    (
                        None
                        if st is None
                        else (st.get(5) if st.get(5) is not None else st.get(1))
                    ),
                    _geo_bbox(gs),
                    (
                        tuple(gs.get(2).items)
                        if gs is not None and gs.get(2) is not None
                        else ()
                    ),
                )
            )
    return tuple(out)


def _json(path: str, key: str, text: Optional[str]):
    """(value, error) of the JSON ``text`` of footer key ``key``: an absent key gives (None, None); a value that is
    not a JSON object gives (None, a message that names the file)."""
    if text is None:
        return None, None
    try:
        value = json.loads(text)
    except (ValueError, RecursionError) as e:
        return (
            None,
            f"{path}: the {key} key is not valid JSON ({type(e).__name__}: {e})",
        )
    if not isinstance(value, dict):
        return None, f"{path}: the {key} key is not a JSON object"
    return value, None


def facts_from_fmd(path: str, fmd) -> FooterFacts:
    """The facts of the decoded footer ``fmd`` of the file ``path``. Raises FooterError, naming ``path``, for a footer
    whose schema or row groups cannot be read (a count that overruns the elements, nesting past the recursion limit).
    A missing or malformed ``geo`` / row metadata key is no error here: ``geo_error`` carries the reason.
    """
    try:
        root = _tree(fmd.get(2).items)
        chunks = _chunks(fmd)
        kv = F.key_values(fmd)
    except RecursionError:
        raise F.FooterError(
            f"{path}: not a Parquet footer (the schema is nested too deeply)"
        ) from None
    except (F.FooterError, AttributeError, TypeError) as e:
        raise F.FooterError(
            f"{path}: not a Parquet footer (schema or row groups: {e})"
        ) from e
    geo, geo_error = _json(path, "geo", kv.get("geo"))
    row_metadata, _ = _json(path, SPARK_ROW_METADATA, kv.get(SPARK_ROW_METADATA))
    return FooterFacts(
        path, fmd.get(3) or 0, root, kv, geo, geo_error, row_metadata, chunks
    )


def read_facts(path: str, *, cap_bytes: int) -> FooterFacts:
    """Read and decode the footer of ``path`` (tail only; see _files.read_footer_bytes)."""
    from databricks.labs.gbx.geoparquet._files import read_footer_bytes

    return facts_from_fmd(
        path, F.decode_footer(read_footer_bytes(path, cap_bytes=cap_bytes), path)
    )
