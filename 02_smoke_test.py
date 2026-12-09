# Databricks notebook source
# MAGIC %pip install -q "mlflow[databricks]>=3.4,<4" "databricks-sdk>=0.50" openai
dbutils.library.restartPython()

# COMMAND ----------

import mlflow
from trey_config import EXPERIMENT_PATH

mlflow.set_experiment(EXPERIMENT_PATH)   # traces land in the lab experiment
mlflow.openai.autolog()                   # autologging: every chat completion becomes a child span

import trey_assistant as ta

print(ta.answer("Give me a full briefing on PRJ-101: owner, protocols and most recent lab results.",
                user_id="you@treyresearch.example", session_id="smoke-1", run_tag="smoke"))
