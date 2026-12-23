# Data dictionary

`spec.py` is the single source of truth for every source and staging column: name, type, description, PII level, owner, known issues and tests.

Regenerate the dbt YAML and the Markdown dictionary after editing it:

```bash
cd dbt
python data_dictionary/generate.py .
dbt parse   # validates the YAML
```

Outputs:
- `models/staging/<source>/_<source>__sources.yml`: raw tables, owners, freshness, PII tags
- `models/staging/<source>/_<source>__models.yml`: staging models, column docs, tests
- `docs/data_dictionary.md`: readable dictionary for the README / reviewers

Also run `dbt docs generate && dbt docs serve` for the browsable version with lineage. Set `+persist_docs: {relation: true, columns: true}` in dbt_project.yml to copy descriptions into BigQuery.
