# glucose-poc

Minimal Azure Databricks PoC: a Declarative Automation Bundle (formerly Databricks
Asset Bundle) that deploys a serverless medallion pipeline on **100% synthetic
(no PHI)** glucose telemetry.

```
generate_data ──> landing volume ──> bronze ──> silver ──> gold
 (numpy/Faker)        (CSV)           (raw)     (clean)  (patient-day)
```

| Layer  | Tables                                      | What it does                                         |
|--------|---------------------------------------------|------------------------------------------------------|
| bronze | `bronze_cgm_readings`, `bronze_pump_events` | Faithful copy of the CSV, all STRING, noise included |
| silver | `silver_cgm_readings`, `silver_pump_events` | Types, 40-400 mg/dL range, dedup, sorting            |
| gold   | `gold_patient_day`                          | Average glucose, time-in-range (70-180), events/day  |

Suggested reading order: `databricks.yml`, then `src/` in the order of the diagram.

## 1. Before the first deploy

You need a **Premium** Azure Databricks workspace with Unity Catalog and
serverless available, and the CLI:

```sh
brew tap databricks/tap && brew install databricks
databricks --version   # >= 1.3
```

Open the new workspace once in the browser (*Launch Workspace* in the Azure
portal) and complete the sign-up if it asks. Until then, the CLI may fail with
`Did not find workspace with specified org ID`.

What to fill in:

| What                       | Where                                   |
|----------------------------|-----------------------------------------|
| Catalog (already existing) | `databricks.yml`, where it says `CHANGE_ME` |
| Schema (optional)          | `databricks.yml`, defaults to `glucose_poc` |
| Workspace host (laptop)    | `databricks auth login`, in step 2      |
| CI secrets                 | GitHub, in step 3                       |

The bundle **creates** the schema. If one with that name already exists, the deploy fails.

## 2. Deploy from your laptop (dev target)

```sh
databricks auth login --host https://adb-XXXXXXXXXXXX.XX.azuredatabricks.net --profile glucose-poc
export DATABRICKS_CONFIG_PROFILE=glucose-poc

databricks catalogs list            # what is my catalog called?
databricks bundle validate
databricks bundle plan              # what it will create, without touching anything
databricks bundle deploy
databricks bundle run glucose_pipeline

# With a different data size, without redeploying:
databricks bundle run glucose_pipeline --params patients=50,days=30
```

To see the result, in the SQL Editor (in dev the schema is prefixed with your user):

```sql
SELECT * FROM <catalog>.dev_<user>_glucose_poc.gold_patient_day
ORDER BY time_in_range_pct;
```

To delete everything, **including the schema and its tables**: `databricks bundle destroy`.

## 3. Deploy from GitHub Actions (prod target)

1. In Databricks, create a service principal, give it access to the workspace and
   generate an **OAuth secret**. Careful: it is the Databricks one, not an Entra ID
   client secret.
2. Grant it permissions on the catalog:

   ```sql
   GRANT USE CATALOG, CREATE SCHEMA ON CATALOG <catalog> TO `<sp-client-id>`;
   ```

3. In GitHub, under *Settings > Secrets and variables > Actions*, create:

   | Secret                     | Value                                             |
   |----------------------------|---------------------------------------------------|
   | `DATABRICKS_HOST`          | `https://adb-XXXXXXXXXXXX.XX.azuredatabricks.net` |
   | `DATABRICKS_CLIENT_ID`     | The service principal's application (client) ID   |
   | `DATABRICKS_CLIENT_SECRET` | The OAuth secret from step 1                      |

A PR only validates; a push to `main` validates and deploys. Until the secrets
exist, the workflow will be red: that is expected.

**Azure DevOps:** it is the same `databricks bundle deploy -t prod` in a `script:` step of `azure-pipelines.yml`, with the same three environment variables; only the runner changes.
