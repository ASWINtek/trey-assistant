# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4"
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("run_tag", "baseline")
RUN_TAG = dbutils.widgets.get("run_tag").strip()

import datetime as dt
import mlflow
from trey_config import EXPERIMENT_PATH, FQ
from trey_sources import (answer_of, extract_citations, latest_traces, retrieved_sources,
                          root_span, source_type_of)
mlflow.set_experiment(EXPERIMENT_PATH)

withdrawn = {r.source_id for r in
             spark.table(f"{FQ}.protocol_index").where("status = 'withdrawn'").collect()}
traces = latest_traces(RUN_TAG)
assert traces, f"No traces found with run_tag={RUN_TAG}"

now, rows = dt.datetime.now(dt.timezone.utc), []
for t in traces:
    answer = answer_of(t)
    retrieved = sorted({r["source_id"] for r in retrieved_sources(t)})
    cited = extract_citations(answer)
    not_retrieved = sorted(set(cited) - set(retrieved))
    meta = t.info.trace_metadata
    rows.append((RUN_TAG, t.info.trace_id, t.info.tags.get("qid"), root_span(t).inputs.get("question"),
                 answer, t.info.tags.get("expected_sources"),
                 sorted({source_type_of(s) for s in retrieved}), retrieved, cited, not_retrieved,
                 bool(not_retrieved), bool(withdrawn & set(retrieved)), bool(withdrawn & set(cited)),
                 meta.get("mlflow.trace.user"), meta.get("mlflow.trace.session"), now))

schema = ("run_tag string, trace_id string, qid string, question string, answer string, "
          "expected_sources string, source_types_retrieved array<string>, "
          "sources_retrieved array<string>, sources_cited array<string>, "
          "cited_not_retrieved array<string>, cited_not_retrieved_flag boolean, "
          "withdrawn_retrieved boolean, withdrawn_cited boolean, "
          "user_id string, session_id string, audited_at timestamp")
table = f"{FQ}.source_audit"
if spark.sql(f"SHOW TABLES IN {FQ} LIKE 'source_audit'").count() > 0:
    spark.sql(f"DELETE FROM {table} WHERE run_tag = :t", args={"t": RUN_TAG})
spark.createDataFrame(rows, schema).write.mode("append").saveAsTable(table)

display(spark.sql(f"""SELECT qid, withdrawn_cited, withdrawn_retrieved, cited_not_retrieved_flag,
                          sources_cited, sources_retrieved, answer
                     FROM {table} WHERE run_tag = :t ORDER BY qid""", args={"t": RUN_TAG}))
