# glucose-poc

PoC mínimo de Azure Databricks: un Asset Bundle que despliega una pipeline
medallion serverless sobre telemetría de glucosa **100% sintética (sin PHI)**.

```
generate_data ──> volume landing ──> bronze ──> silver ──> gold
 (numpy/Faker)       (CSV)          (crudo)   (limpio)  (paciente-día)
```

| Capa   | Tablas                                      | Qué hace                                                |
|--------|---------------------------------------------|---------------------------------------------------------|
| bronze | `bronze_cgm_readings`, `bronze_pump_events` | Copia fiel del CSV, todo STRING, con ruido              |
| silver | `silver_cgm_readings`, `silver_pump_events` | Tipos, rango 40-400 mg/dL, dedup, orden                 |
| gold   | `gold_patient_day`                          | Glucosa promedio, time-in-range (70-180), eventos/día   |

Orden de lectura sugerido: `databricks.yml`, y luego `src/` en el orden del diagrama.

## 1. Antes del primer deploy

Necesitas un workspace de Azure Databricks **Premium**, con Unity Catalog y
serverless disponibles, y la CLI:

```sh
brew tap databricks/tap && brew install databricks
databricks --version   # >= 1.3
```

Qué rellenar:

| Qué                     | Dónde                                            |
|-------------------------|--------------------------------------------------|
| Catalog (ya existente)  | `databricks.yml`, donde dice `CHANGE_ME`         |
| Schema (opcional)       | `databricks.yml`, por defecto `glucose_poc`      |
| Workspace host (laptop) | `databricks auth login`, en el paso 2            |
| Secrets de CI           | GitHub, en el paso 3                             |

El bundle **crea** el schema. Si ya existe uno con ese nombre, el deploy falla.

## 2. Deploy desde la laptop (target dev)

```sh
databricks auth login --host https://adb-XXXXXXXXXXXX.XX.azuredatabricks.net --profile glucose-poc
export DATABRICKS_CONFIG_PROFILE=glucose-poc

databricks catalogs list            # ¿cómo se llama mi catalog?
databricks bundle validate
databricks bundle plan              # qué va a crear, sin tocar nada
databricks bundle deploy
databricks bundle run glucose_pipeline

# Con otro volumen de datos, sin redesplegar:
databricks bundle run glucose_pipeline --params patients=50,days=30
```

Para ver el resultado, en el SQL Editor (en dev el schema lleva tu usuario como prefijo):

```sql
SELECT * FROM <catalog>.dev_<usuario>_glucose_poc.gold_patient_day
ORDER BY time_in_range_pct;
```

Para borrar todo, **incluidos el schema y sus tablas**: `databricks bundle destroy`.

## 3. Deploy desde GitHub Actions (target prod)

1. En Databricks, crea un service principal, dale acceso al workspace y genera
   un **OAuth secret**. Ojo: es el de Databricks, no un client secret de Entra ID.
2. Dale permisos sobre el catalog:

   ```sql
   GRANT USE CATALOG, CREATE SCHEMA ON CATALOG <catalog> TO `<client-id-del-sp>`;
   ```

3. En GitHub, *Settings > Secrets and variables > Actions*, crea:

   | Secret                     | Valor                                              |
   |----------------------------|----------------------------------------------------|
   | `DATABRICKS_HOST`          | `https://adb-XXXXXXXXXXXX.XX.azuredatabricks.net`  |
   | `DATABRICKS_CLIENT_ID`     | Application (client) ID del service principal      |
   | `DATABRICKS_CLIENT_SECRET` | El OAuth secret del punto 1                        |

Un PR solo valida; un push a `main` valida y despliega. Hasta que existan los
secrets, el workflow saldrá en rojo: es esperado.

**Azure DevOps:** es el mismo `databricks bundle deploy -t prod` en un paso `script:` de `azure-pipelines.yml`, con las mismas tres variables de entorno; solo cambia el runner.
