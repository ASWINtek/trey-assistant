# trey_assistant.py - Trey Research multi-source knowledge assistant, instrumented with MLflow Tracing
#   protocol_doc      -> <FQ>.protocol_index           RETRIEVER span  search_protocols
#   project_registry  -> <FQ>.project_registry         RETRIEVER span  lookup_projects
#   lab_results       -> <FQ>.get_lab_results(<id>)    TOOL span       get_lab_results
import re

import mlflow
from mlflow.entities import Document, SpanType
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from trey_config import APP_VERSION, CATALOG, FQ, LLM_ENDPOINT, UNIQUE, URI_PREFIX

assert "<" not in CATALOG + UNIQUE, "Edit trey_config.py first: set UNIQUE and CATALOG"

spark = SparkSession.getActiveSession()
_index_cache = None
_llm_client = None

STOPWORDS = {"a", "an", "and", "are", "at", "be", "by", "did", "do", "does", "for", "from", "give",
             "how", "i", "in", "is", "it", "me", "of", "on", "or", "should", "the", "their", "they",
             "this", "to", "use", "was", "were", "what", "when", "which", "who", "with", "any"}
LAB_WORDS = {"result", "results", "run", "runs", "qc", "sample", "samples", "negative", "latest",
             "measured", "values", "data", "il-6"}

SYSTEM_PROMPT = """You are the Trey Research lab knowledge assistant.
Answer the scientist's question using ONLY the CONTEXT.
Each context block starts with its source ID in square brackets,
for example [PRT-021-v3], [PRJ-104] or [LAB-PRJ-104].
Rules:
1. End every sentence with the source ID(s) it relies on, in square brackets, exactly as in the CONTEXT.
2. Cite only source IDs that appear in the CONTEXT. Never invent an ID.
3. If two sources disagree, say so and cite both.
4. If the CONTEXT does not contain the answer, reply: I could not find this in the approved sources.
5. Answer in at most 120 words."""


def _tokens(text: str) -> set:
    return {t for t in re.findall(r"[a-z0-9][a-z0-9\-]*", text.lower())
            if len(t) >= 2 and t not in STOPWORDS}


def _llm():
    global _llm_client
    if _llm_client is None:
        from databricks.sdk import WorkspaceClient
        _llm_client = WorkspaceClient().serving_endpoints.get_open_ai_client()
    return _llm_client


def _load_index() -> list:
    """Protocol index, loaded once per Python session."""
    global _index_cache
    if _index_cache is None:
        df = spark.table(f"{FQ}.protocol_index")
        _index_cache = [r.asDict() for r in df.collect()]
    return _index_cache


@mlflow.trace(name="search_protocols", span_type=SpanType.RETRIEVER)
def search_protocols(query: str, protocol_ids: list = None, top_k: int = 3) -> list:
    words, wanted = _tokens(query), set(protocol_ids or [])
    scored = []
    for row in _load_index():
        score = len(words & _tokens(row["title"] + " " + row["content"]))
        score += 5 if row["doc_id"] in wanted else 0
        if score > 0:
            scored.append((-score, row["source_id"], row))
    hits = [row for _, _, row in sorted(scored, key=lambda x: (x[0], x[1]))[:top_k]]
    mlflow.get_current_active_span().set_attributes({
        "source_type": "protocol_doc",
        "source_id": [r["source_id"] for r in hits],
        "doc_uri": [r["doc_uri"] for r in hits],
        "retriever.top_k": top_k,
    })
    return [Document(id=r["chunk_id"], page_content=r["content"],
                     metadata={"doc_uri": r["doc_uri"], "chunk_id": r["chunk_id"],
                               "source_id": r["source_id"], "source_type": "protocol_doc",
                               "title": r["title"]})
            for r in hits]


@mlflow.trace(name="lookup_projects", span_type=SpanType.RETRIEVER)
def lookup_projects(project_ids: list) -> list:
    rows = (spark.table(f"{FQ}.project_registry")
            .where(F.col("project_id").isin(project_ids)).orderBy("project_id").collect())
    docs = []
    for r in rows:
        uri = f"{URI_PREFIX}.project_registry/{r.project_id}"
        docs.append(Document(
            id=r.project_id,
            page_content=(f"Project {r.project_id} ({r.project_name}): "
                          f"lead scientist {r.lead_scientist}; status {r.status}; "
                          f"started {r.start_date}; "
                          f"protocols {r.protocol_ids.replace(';', ', ')}."),
            metadata={"doc_uri": uri, "source_id": r.project_id, "source_type": "project_registry",
                      "title": r.project_name, "protocol_ids": r.protocol_ids}))
    mlflow.get_current_active_span().set_attributes({
        "source_type": "project_registry",
        "source_id": [d.metadata["source_id"] for d in docs],
        "doc_uri": [d.metadata["doc_uri"] for d in docs],
    })
    return docs


@mlflow.trace(name="get_lab_results", span_type=SpanType.TOOL)
def get_lab_results(project_id: str) -> list:
    rows = spark.sql(f"SELECT * FROM {FQ}.get_lab_results(:project_id)",
                     args={"project_id": project_id}).collect()
    mlflow.get_current_active_span().set_attributes({
        "source_type": "lab_results",
        "source_id": [f"LAB-{project_id}"],
        "doc_uri": [f"{URI_PREFIX}.get_lab_results?project_id={project_id}"],
        "tool.function": f"{FQ}.get_lab_results",
    })
    return [{k: (str(v) if k == "run_date" else v) for k, v in r.asDict().items()} for r in rows]


def _text_of(content) -> str:
    if isinstance(content, str):
        return content.strip()
    parts = [p.get("text", "") for p in (content or [])
             if isinstance(p, dict) and p.get("type") == "text"]
    return "".join(parts).strip()


@mlflow.trace(name="generate_answer", span_type=SpanType.LLM)
def generate_answer(question: str, context: str) -> str:
    mlflow.get_current_active_span().set_attributes(
        {"llm.endpoint": LLM_ENDPOINT, "llm.temperature": 0.0})
    response = _llm().chat.completions.create(
        model=LLM_ENDPOINT, temperature=0.0, max_tokens=500,
        messages=[{"role": "system", "content": SYSTEM_PROMPT},
                  {"role": "user", "content": f"QUESTION:\n{question}\n\nCONTEXT:\n{context}"}])
    return _text_of(response.choices[0].message.content)


def _format_context(docs: list, lab: dict) -> str:
    blocks = [f"[{d.metadata['source_id']}] {d.metadata.get('title', '')}\n{d.page_content}"
              for d in docs]
    for pid, rows in lab.items():
        lines = [f"- {r['run_date']} | {r['assay']} | {r['analyte']} | sample {r['sample_id']} | "
                 f"{r['value']} {r['unit']} | QC {r['qc_status']}" for r in rows]
        lines = lines or ["- no results on file"]
        blocks.append(f"[LAB-{pid}] Lab results for {pid}, newest first\n" + "\n".join(lines))
    return "\n\n".join(blocks) if blocks else "(no context found)"


@mlflow.trace(name="trey_assistant", span_type=SpanType.AGENT)
def answer(question: str, user_id: str = "anonymous", session_id: str = "adhoc",
           run_tag: str = "adhoc") -> str:
    mlflow.update_current_trace(
        metadata={"mlflow.trace.user": user_id, "mlflow.trace.session": session_id},
        tags={"app": "trey-assistant", "app_version": APP_VERSION, "run_tag": run_tag,
              "user_id": user_id, "session_id": session_id})
    project_ids = sorted(set(re.findall(r"PRJ-\d{3}", question.upper())))
    projects = lookup_projects(project_ids) if project_ids else []
    protocol_ids = sorted({p for d in projects for p in d.metadata["protocol_ids"].split(";") if p})
    protocols = search_protocols(question, protocol_ids)
    lab = {}
    if project_ids and _tokens(question) & LAB_WORDS:
        for pid in project_ids:
            lab[pid] = get_lab_results(pid)
    return generate_answer(question, _format_context(projects + protocols, lab))
