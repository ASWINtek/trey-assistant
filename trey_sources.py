# trey_sources.py - source helpers shared by the assistant, audit, scorer and gate (no Spark)
import re

import mlflow
from mlflow.entities import Feedback, SpanType, Trace
from mlflow.genai.scorers import scorer

CITATION_RE = re.compile(r"^(PRT-\d{3}(-v\d+)?|PRJ-\d{3}|LAB-PRJ-\d{3})$")
BRACKET_RE = re.compile(r"\[([^\[\]]+)\]")


def source_type_of(source_id: str) -> str:
    if source_id.startswith("PRT-"):
        return "protocol_doc"
    if source_id.startswith("PRJ-"):
        return "project_registry"
    if source_id.startswith("LAB-"):
        return "lab_results"
    return "unknown"


def extract_citations(answer: str) -> list:
    """Source IDs cited in square brackets, e.g. [PRT-014-v2] or [PRJ-104, LAB-PRJ-104]."""
    cited = []
    for group in BRACKET_RE.findall(answer or ""):
        for token in re.split(r"[,;]|\band\b", group):
            token = re.sub(r"-V(\d+)$", r"-v\1", token.strip())
            if CITATION_RE.match(token) and token not in cited:
                cited.append(token)
    return cited


def root_span(trace: Trace):
    return next(s for s in trace.data.spans if s.parent_id is None)


def answer_of(trace: Trace) -> str:
    out = root_span(trace).outputs
    return out if isinstance(out, str) else str(out or "")


def _as_list(value) -> list:
    if value is None:
        return []
    return [str(v) for v in value] if isinstance(value, (list, tuple)) else [str(value)]


def retrieved_sources(trace: Trace) -> list:
    """One row per source returned by a RETRIEVER or TOOL span, read from its span attributes."""
    rows = []
    for span in trace.data.spans:
        if span.span_type in (SpanType.RETRIEVER, SpanType.TOOL):
            ids = _as_list(span.get_attribute("source_id"))
            uris = _as_list(span.get_attribute("doc_uri"))
            for i, source_id in enumerate(ids):
                rows.append({
                    "span": span.name,
                    "span_type": span.span_type,
                    "source_type": span.get_attribute("source_type"),
                    "source_id": source_id,
                    "doc_uri": uris[i] if i < len(uris) else None,
                })
    return rows


def expected_sources(trace: Trace) -> set:
    return {s for s in (trace.info.tags.get("expected_sources") or "").split(",") if s}


def latest_traces(run_tag: str) -> list:
    """Traces of one run that carry a qid tag; newest trace per question if a run was repeated."""
    traces = mlflow.search_traces(
        filter_string=f"tags.run_tag = '{run_tag}'", return_type="list", max_results=1000
    )
    latest = {}
    for t in sorted(traces, key=lambda t: t.info.request_time):
        if t.info.tags.get("qid"):
            latest[t.info.tags["qid"]] = t
    return [latest[k] for k in sorted(latest)]


@scorer
def source_coverage(trace: Trace) -> Feedback:
    """Share of the expected source types that the answer both retrieved and cited."""
    expected = expected_sources(trace)
    if not expected:
        return Feedback(value=0.0, rationale="Trace has no expected_sources tag.")
    retrieved = {r["source_type"] for r in retrieved_sources(trace)}
    cited = {source_type_of(c) for c in extract_citations(answer_of(trace))}
    covered = expected & retrieved & cited
    missing = sorted(expected - covered)
    return Feedback(
        value=round(len(covered) / len(expected), 3),
        rationale=(f"expected={sorted(expected)} retrieved={sorted(retrieved)} "
                   f"cited={sorted(cited)} missing={missing or 'none'}"),
    )
