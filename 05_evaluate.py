# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4"
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("run_tag", "fixed")
RUN_TAG = dbutils.widgets.get("run_tag").strip()

import datetime as dt, json
import mlflow
from mlflow.genai.scorers import Guidelines, RetrievalGroundedness, RetrievalRelevance
from trey_config import EXPERIMENT_PATH, FQ, JUDGE_MODEL
from trey_sources import latest_traces, source_coverage
mlflow.set_experiment(EXPERIMENT_PATH)

scorers = [
    RetrievalRelevance(model=JUDGE_MODEL),        # is each retrieved chunk relevant to the question?
    RetrievalGroundedness(model=JUDGE_MODEL),     # is the answer supported by the retrieved context?
    Guidelines(name="names_its_source", model=JUDGE_MODEL, guidelines=[
        "The response must name the source of every fact it states, using source IDs "
        "in square brackets such as [PRT-014-v2], [PRJ-104] or [LAB-PRJ-104].",
        "If the response cannot answer, it must say so instead of guessing.",
    ]),
    source_coverage,                              # code scorer: expected types retrieved AND cited
]

traces = latest_traces(RUN_TAG)
ids = {t.info.trace_id for t in traces}
data = mlflow.search_traces(filter_string=f"tags.run_tag = '{RUN_TAG}'", max_results=1000)
data = data[data["trace_id"].isin(ids)]
print(f"Evaluating {len(data)} traces for run_tag={RUN_TAG}")

with mlflow.start_run(run_name=f"eval-{RUN_TAG}") as run:
    mlflow.set_tag("run_tag", RUN_TAG)
    results = mlflow.genai.evaluate(data=data, scorers=scorers)

coverage = round(sum(source_coverage(trace=t).value for t in traces) / len(traces), 3)
print(json.dumps(results.metrics, indent=2, default=str))
print("source_coverage (mean) =", coverage)

summary = (RUN_TAG, run.info.run_id, len(traces), coverage,
           json.dumps(results.metrics, default=str), dt.datetime.now(dt.timezone.utc))
(spark.createDataFrame([summary],
                       "run_tag string, eval_run_id string, n_traces int, source_coverage double, "
                       "metrics_json string, evaluated_at timestamp")
 .write.mode("append").saveAsTable(f"{FQ}.eval_summary"))
