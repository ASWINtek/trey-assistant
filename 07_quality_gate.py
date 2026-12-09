# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4"
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("run_tag", "fixed")
RUN_TAG = dbutils.widgets.get("run_tag").strip()

import datetime as dt
import mlflow
from trey_config import COVERAGE_THRESHOLD, EXPECTED_QUESTIONS, EXPERIMENT_PATH, FQ
from trey_sources import latest_traces, source_coverage
mlflow.set_experiment(EXPERIMENT_PATH)

traces = latest_traces(RUN_TAG)
scores = [source_coverage(trace=t).value for t in traces]
coverage = round(sum(scores) / len(scores), 3) if scores else 0.0
audit = spark.sql(f"""SELECT count(*) AS n, count_if(withdrawn_cited) AS w
                      FROM {FQ}.source_audit WHERE run_tag = :t""", args={"t": RUN_TAG}).first()
checks = {
    f"all {EXPECTED_QUESTIONS} questions answered and audited":
        len(traces) == EXPECTED_QUESTIONS == audit.n,
    f"source_coverage {coverage} >= {COVERAGE_THRESHOLD}": coverage >= COVERAGE_THRESHOLD,
    f"answers citing a withdrawn source = {audit.w}": audit.w == 0,
}
status = "PASS" if all(checks.values()) else "FAIL"
for name, ok in checks.items():
    print("PASS" if ok else "FAIL", "-", name)

me = spark.sql("SELECT current_user()").first()[0]
row = (RUN_TAG, coverage, int(audit.w), int(audit.n), status, me, dt.datetime.now(dt.timezone.utc))
(spark.createDataFrame([row], "run_tag string, source_coverage double, withdrawn_citations int, "
                              "audited_answers int, status string, checked_by string, "
                              "checked_at timestamp")
 .write.mode("append").saveAsTable(f"{FQ}.gate_results"))

if status != "PASS":
    raise Exception(f"Quality gate FAILED for run_tag={RUN_TAG}: "
                    + "; ".join(n for n, ok in checks.items() if not ok))
print(f"Quality gate PASSED for run_tag={RUN_TAG}")
