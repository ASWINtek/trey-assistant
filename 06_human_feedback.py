# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4"
dbutils.library.restartPython()

# COMMAND ----------

import mlflow
from mlflow.entities.assessment import AssessmentSource, AssessmentSourceType
from trey_config import EXPERIMENT_PATH
from trey_sources import answer_of, latest_traces
mlflow.set_experiment(EXPERIMENT_PATH)

reviewer = spark.sql("SELECT current_user()").first()[0]
by_qid = {t.info.tags.get("qid"): t for t in latest_traces("fixed")}
for qid in ("Q03", "Q13", "Q14"):
    print(qid, "->", answer_of(by_qid[qid]), "\n")

# COMMAND ----------

# Read the three answers above, then set value (True = acceptable) and rationale to YOUR judgement.
REVIEWS = [
    ("Q03", True,  "Gives the 1:6 split from the active protocol PRT-014-v2 and cites it."),
    ("Q13", True,  "Lead, status, results and protocol are all present and each is attributed."),
    ("Q14", False, "Check the count: NTC-108-01 is a control, not a sample - "
                   "only S-108-03 and S-108-05 are negative."),
]
for qid, ok, why in REVIEWS:
    mlflow.log_feedback(
        trace_id=by_qid[qid].info.trace_id, name="scientist_review", value=ok, rationale=why,
        source=AssessmentSource(source_type=AssessmentSourceType.HUMAN, source_id=reviewer))
print("Logged scientist_review on", [r[0] for r in REVIEWS])
