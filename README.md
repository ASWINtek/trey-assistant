# trey-assistant

Lab B9 - GenAI Observability & Tracing (Trey Research multi-source knowledge assistant).

Clone this repository into a Databricks Git folder named `trey-assistant`, create your branch
`lab-<unique>`, and follow the lab guide.

- `trey_config.py` - the only file learners edit (UNIQUE, CATALOG = the existing workspace catalog, SCHEMA)
- `trey_sources.py` - shared source helpers and the `source_coverage` code scorer
- `trey_assistant.py` - the instrumented assistant (MLflow Tracing)
- `01_setup_data` ... `08_release` - lab notebooks (Databricks source format)

The lab never creates a Unity Catalog catalog: it uses the workspace catalog that Azure Databricks
created with the workspace, and creates only the schema `trey_ops` (or uses `default`).

The planted fault is in `trey_assistant.py`, function `_load_index`: it does not filter on `status`.
Do not apply the fix before Part 5 of the guide.
