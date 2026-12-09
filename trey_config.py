# trey_config.py - the only file you edit (in your Git folder, on branch lab-<unique>).
# Every notebook and the job read these names.
UNIQUE = "<unique>"               # 2-6 lowercase letters/digits, e.g. mam01
CATALOG = "<workspace_catalog>"   # the EXISTING workspace catalog (named after your workspace).
                                  # The lab never creates a catalog.
SCHEMA = "trey_ops"               # created inside CATALOG; set "default" if you cannot create schemas
FQ = f"`{CATALOG}`.`{SCHEMA}`"    # quoted, so a workspace name with hyphens also works
URI_PREFIX = f"uc://{CATALOG}.{SCHEMA}"   # used in doc_uri span attributes

EXPERIMENT_PATH = f"/Shared/trey-assistant-{UNIQUE}"   # traces land here
JOB_NAME = "trey-assistant-batch"

LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"   # assistant model (pay-per-token)
JUDGE_MODEL = "databricks:/databricks-gpt-oss-120b"       # model behind every LLM judge
APP_VERSION = "1.0.0"

COVERAGE_THRESHOLD = 0.9     # quality gate: minimum mean source_coverage
EXPECTED_QUESTIONS = 15      # quality gate: every question must be answered and audited
