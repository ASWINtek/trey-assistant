# Databricks notebook source
# MAGIC %pip install -q "databricks-sdk>=0.50"
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("approved_by", "")
dbutils.widgets.text("gate_run_tag", "fixed")
APPROVER = dbutils.widgets.get("approved_by").strip()
GATE_TAG = dbutils.widgets.get("gate_run_tag").strip()

import datetime as dt, os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs
from trey_config import FQ, JOB_NAME, UNIQUE

# 1. Release preconditions: a human approval and a passing gate
assert APPROVER, "Release blocked: enter the approver in the approved_by widget"
gate = spark.sql(f"""SELECT status, source_coverage, withdrawn_citations, checked_at
                     FROM {FQ}.gate_results WHERE run_tag = :t
                     ORDER BY checked_at DESC LIMIT 1""", args={"t": GATE_TAG}).first()
assert gate is not None and gate.status == "PASS", \
    f"Release blocked: latest gate for {GATE_TAG} is not PASS"
print(f"Gate {GATE_TAG}: PASS (coverage {gate.source_coverage}, "
      f"withdrawn citations {gate.withdrawn_citations})")

# 2. Deploy the scheduled job: replay -> audit -> evaluate -> gate (serverless tasks)
w = WorkspaceClient()
me = w.current_user.me().user_name
folder = os.getcwd().removeprefix("/Workspace")       # this Git folder

# Which commit is being released? (read from the Git folder)
def git_folder_info(path):
    for prefix in (path, "/Workspace" + path):
        try:
            for r in w.repos.list(path_prefix=prefix):
                if r.path.removeprefix("/Workspace") == path:
                    return r
        except Exception as err:          # plain folder or API not reachable
            print("Git lookup skipped:", err)
    return None

repo = git_folder_info(folder)
branch = repo.branch if repo else "not-a-git-folder"
commit = repo.head_commit_id if repo else "n/a"
print(f"Releasing {folder} from branch {branch} at commit {commit[:12]}")

def task(key, notebook, after=None):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{folder}/{notebook}",
                                        base_parameters={"run_tag": "batch-{{job.run_id}}"},
                                        source=jobs.Source.WORKSPACE),
        depends_on=[jobs.TaskDependency(task_key=after)] if after else None,
        timeout_seconds=1800)

settings = dict(
    name=JOB_NAME,
    tasks=[task("replay_questions", "03_run_questions"),
           task("source_audit", "04_source_audit", "replay_questions"),
           task("evaluate", "05_evaluate", "source_audit"),
           task("quality_gate", "07_quality_gate", "evaluate")],
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 6 * * ?", timezone_id="Asia/Kolkata",
                               pause_status=jobs.PauseStatus.PAUSED),
    max_concurrent_runs=1,
    email_notifications=jobs.JobEmailNotifications(on_failure=[me]),
    tags={"app": "trey-assistant", "lab": UNIQUE, "approved_by": APPROVER, "gate_run_tag": GATE_TAG,
          "git_branch": branch, "git_commit": commit},
)
mine = [j for j in w.jobs.list(name=JOB_NAME) if j.creator_user_name == me]
if mine:
    job_id = mine[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**settings))
    action = "updated"
else:
    job_id = w.jobs.create(**settings).job_id
    action = "created"

# 3. Release record
record = (JOB_NAME, job_id, action, APPROVER, GATE_TAG, float(gate.source_coverage), branch, commit,
          dt.datetime.now(dt.timezone.utc))
(spark.createDataFrame([record], "job_name string, job_id long, action string, approved_by string, "
                                 "gate_run_tag string, source_coverage double, git_branch string, "
                                 "git_commit string, released_at timestamp")
 .write.mode("append").saveAsTable(f"{FQ}.release_log"))
url = f"{w.config.host}/jobs/{job_id}"
displayHTML(f'Job <b>{JOB_NAME}</b> {action}: <a href="{url}" target="_blank">open job {job_id}</a>')
