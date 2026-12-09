# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4" "databricks-sdk>=0.50" openai
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("run_tag", "baseline")
RUN_TAG = dbutils.widgets.get("run_tag").strip()

import mlflow
from trey_config import EXPERIMENT_PATH, FQ
mlflow.set_experiment(EXPERIMENT_PATH)
mlflow.openai.autolog()
import trey_assistant as ta

questions = spark.table(f"{FQ}.questions").orderBy("qid").collect()
answered = []
for q in questions:
    text = ta.answer(q.question, user_id=q.user_id, session_id=q.session_id, run_tag=RUN_TAG)
    answered.append((q, mlflow.get_last_active_trace_id()))
    print(f"{q.qid}  {text[:110]!r}")

mlflow.flush_trace_async_logging()        # make sure every trace is persisted before tagging it
for q, trace_id in answered:
    mlflow.set_trace_tag(trace_id, "qid", q.qid)
    mlflow.set_trace_tag(trace_id, "expected_sources", q.expected_sources)
print(f"{len(answered)} traces written with run_tag={RUN_TAG}")

# COMMAND ----------

# Trace shape check: did each trace retrieve every expected source type, with complete span attributes?
from trey_sources import retrieved_sources
rows = []
for q, trace_id in answered:
    t = mlflow.get_trace(trace_id)
    got = {r["source_type"] for r in retrieved_sources(t)}
    want = set(q.expected_sources.split(","))
    gaps = [s.name for s in t.data.spans if s.span_type in ("RETRIEVER", "TOOL")
            and any(not s.get_attribute(k) for k in ("source_type", "source_id", "doc_uri"))]
    rows.append((q.qid, ",".join(sorted(want)), ",".join(sorted(got)), want <= got,
                 ",".join(sorted({s.span_type for s in t.data.spans})), ",".join(gaps) or "-"))
schema = ("qid string, expected string, retrieved string, all_expected_retrieved boolean, "
          "span_types string, attribute_gaps string")
display(spark.createDataFrame(rows, schema))
