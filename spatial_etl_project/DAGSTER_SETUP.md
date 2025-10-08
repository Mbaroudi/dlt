# Dagster Lineage & Documentation Setup

**Purpose:** Add dbt-style lineage visualization and asset catalog to your spatial ETL without changing your dlt pipelines.

---

## Quick Start

### 1. Install Dagster

```bash
pip install dagster dagster-webserver
```

Or add to `requirements.txt`:
```
dagster>=1.5.0
dagster-webserver>=1.5.0
```

### 2. Launch Dagster UI

```bash
cd spatial_etl_project
dagster dev -f dagster_assets.py
```

**Open browser:** http://localhost:3000

### 3. Materialize Assets

In the Dagster UI:
1. Click **"Assets"** in left sidebar
2. Select all assets
3. Click **"Materialize all"**
4. Watch real-time execution

---

## What You Get

### 1. **Visual Lineage Graph** 🎯

Interactive DAG showing data flow:

```
raw_cities ─────┬─→ cities_buffered ──────┐
                │                          │
                ├─→ cities_web_mercator    ├─→ spatial_summary
                │                          │
                └─→ city_distances ────────┘

raw_countries
```

**Features:**
- Click nodes to see asset details
- Trace upstream/downstream dependencies
- Impact analysis ("what breaks if I change this?")

### 2. **Asset Catalog** 📊

Each asset shows:
- Description and metadata
- Run history
- Row counts and data stats
- Sample data previews
- Data quality checks

### 3. **Execution Logs** 📝

- Real-time pipeline execution
- dlt loading progress
- Transformation metrics
- Error tracking

### 4. **Metadata & Stats** 📈

Automatically captured:
- Rows loaded/transformed
- Processing time
- Data quality metrics
- Sample data

---

## Architecture

### Dagster wraps your dlt pipelines:

```python
@asset
def raw_cities(context):
    # Your existing dlt code
    pipeline = dlt.pipeline(...)
    info = pipeline.run(geojson_source())
    
    # Dagster captures metadata
    return MaterializeResult(metadata={
        "rows": row_count,
        "source": "GeoJSON"
    })
```

**No changes to your dlt logic!**

---

## Assets Included

### Raw Data (Extract & Load)

#### `raw_cities`
- **Source:** `data/geojson/cities.geojson`
- **Destination:** DuckDB table `spatial_examples.cities`
- **Tool:** dlt pipeline
- **Metadata:** Row count, schema preview

#### `raw_countries`
- **Source:** `data/shapefiles/ne_110m_admin_0_countries.shp`
- **Destination:** DuckDB table `spatial_examples.countries`
- **Tool:** dlt + GDAL/OGR
- **Fallback:** Gracefully skips if GDAL not installed

### Transformations

#### `cities_buffered`
- **Input:** `raw_cities`
- **Operation:** 1km buffer zones (ST_Buffer)
- **Output:** Table with buffer geometries
- **Metadata:** Buffer area stats

#### `cities_web_mercator`
- **Input:** `raw_cities`
- **Operation:** CRS transformation (WGS84 → Web Mercator)
- **Output:** Cities in EPSG:3857
- **Metadata:** Transformation method

### Analytics

#### `city_distances`
- **Input:** `raw_cities`
- **Operation:** Distance matrix (all pairs)
- **Output:** n*(n-1)/2 distance calculations
- **Metadata:** Min/max/avg distances

#### `spatial_summary`
- **Input:** All upstream assets
- **Operation:** Aggregate statistics
- **Output:** Summary metrics + data quality report
- **Metadata:** Total stats, quality checks

---

## Usage Examples

### View Asset Details

```bash
# In Dagster UI:
1. Click "Assets" → "raw_cities"
2. See:
   - Lineage graph
   - Run history
   - Metadata (rows loaded, schema)
   - Sample data preview
```

### Materialize Specific Asset

```bash
# CLI:
dagster asset materialize -m dagster_assets -a raw_cities

# Or in UI:
Click asset → "Materialize"
```

### Run Full Pipeline

```bash
# Materialize all assets in dependency order:
dagster asset materialize -m dagster_assets --select '*'
```

### Check Impact Analysis

```bash
# What depends on raw_cities?
# In UI: Click raw_cities → View downstream assets
# Shows: cities_buffered, cities_web_mercator, city_distances, spatial_summary
```

---

## Extending the Lineage

### Add New Asset

```python
@asset(
    group_name="spatial_analytics",
    description="Find nearest neighbor for each city",
    ins={"raw_cities": AssetIn(key=AssetKey("raw_cities"))},
)
def nearest_neighbors(context, raw_cities):
    """Calculate nearest neighbor distances"""
    import duckdb
    conn = duckdb.connect("geojson_cities.duckdb")
    
    # Your logic here
    conn.execute("""
        CREATE TABLE nearest_neighbors AS
        SELECT ...
    """)
    
    return MaterializeResult(
        metadata={"algorithm": "KNN", "k": 1}
    )
```

**Automatically appears in lineage graph!**

### Add Data Quality Checks

```python
@asset
def cities_quality_check(context, raw_cities):
    """Validate geometry quality"""
    import duckdb
    conn = duckdb.connect("geojson_cities.duckdb")
    
    # Check for invalid geometries
    invalid = conn.execute("""
        SELECT COUNT(*) FROM spatial_examples.cities
        WHERE geometry IS NULL
    """).fetchone()[0]
    
    if invalid > 0:
        context.log.warning(f"{invalid} cities have null geometries")
    
    return MaterializeResult(
        metadata={
            "total_cities": row_count,
            "invalid_geometries": invalid,
            "quality_score": f"{(1 - invalid/row_count)*100:.1f}%"
        }
    )
```

---

## Configuration

### Custom Database Path

```python
# Edit dagster_assets.py
DB_PATH = "custom_spatial.duckdb"

conn = duckdb.connect(DB_PATH)
```

### Schedule Assets

```python
from dagster import ScheduleDefinition

daily_refresh = ScheduleDefinition(
    name="daily_spatial_refresh",
    cron_schedule="0 2 * * *",  # 2 AM daily
    target="*"  # All assets
)

defs = Definitions(
    assets=[...],
    schedules=[daily_refresh]
)
```

### Sensors (Event-Driven)

```python
from dagster import sensor, RunRequest

@sensor(asset_selection=[raw_cities])
def geojson_file_sensor(context):
    """Trigger when GeoJSON file changes"""
    geojson_path = Path("data/geojson/cities.geojson")
    
    if geojson_path.stat().st_mtime > last_check:
        return RunRequest(run_key=str(geojson_path.stat().st_mtime))
```

---

## Dagster UI Features

### 1. Asset Graph

Visual DAG with:
- Color-coded status (✅ materialized, ⏸️ stale)
- Click to materialize
- Zoom/pan navigation

### 2. Asset Details Page

For each asset:
- **Overview:** Description, compute kind, group
- **Lineage:** Upstream/downstream graph
- **Activity:** Run history timeline
- **Metadata:** Custom stats and previews
- **Partitions:** Time-based slicing (if configured)

### 3. Runs Page

Execution history:
- Status (success/failed)
- Duration
- Assets materialized
- Logs and errors

### 4. Catalog

Searchable asset catalog:
- Filter by group
- Search by name/description
- Bulk operations

---

## Benefits vs dbt

| Feature | dbt | Dagster + dlt |
|---------|-----|---------------|
| Lineage Graph | ✅ | ✅ |
| Asset Catalog | ✅ | ✅ |
| SQL Transforms | ✅ Required | Optional |
| Python Code | Limited | ✅ Full support |
| Extract/Load | ❌ No | ✅ Yes (dlt) |
| Real-time UI | ❌ Static docs | ✅ Live |
| Orchestration | ❌ No | ✅ Built-in |

**Winner for Python ETL:** Dagster + dlt ✅

---

## Troubleshooting

### Port Already in Use

```bash
# Change port:
dagster dev -f dagster_assets.py -p 3001
```

### Assets Not Showing

```bash
# Verify file syntax:
python dagster_assets.py

# Reload:
dagster asset list -m dagster_assets
```

### Database Not Found

```bash
# Run dlt pipeline first:
python examples/01_simple_geojson.py

# Then materialize Dagster assets
```

---

## Production Deployment

### Docker

```dockerfile
FROM python:3.9

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY spatial_etl_project/ .

# Run Dagster daemon + webserver
CMD dagster dev -h 0.0.0.0 -p 3000
```

### Dagster Cloud

```bash
# Deploy to Dagster Cloud (SaaS)
dagster-cloud deployment create

# Push code
git push dagster-cloud main
```

### Kubernetes

Use official Dagster Helm chart:
```bash
helm repo add dagster https://dagster-io.github.io/helm
helm install dagster dagster/dagster
```

---

## Next Steps

### 1. **Run It**
```bash
dagster dev -f dagster_assets.py
```

### 2. **Explore UI**
- View lineage graph
- Materialize assets
- Check metadata

### 3. **Customize**
- Add your own assets
- Add data quality checks
- Configure schedules

### 4. **Integrate**
- Connect to monitoring (Datadog, etc.)
- Add alerting
- Set up CI/CD

---

## Documentation Links

- **Dagster Docs:** https://docs.dagster.io/
- **dlt Docs:** https://dlthub.com/docs
- **Asset Catalog:** https://docs.dagster.io/concepts/assets/software-defined-assets
- **Lineage:** https://docs.dagster.io/concepts/assets/asset-observations

---

## Summary

**You now have:**
- ✅ Visual lineage graph (like dbt)
- ✅ Asset catalog with metadata
- ✅ Real-time monitoring
- ✅ Data quality tracking
- ✅ Zero changes to your dlt ETL code

**Run:** `dagster dev -f dagster_assets.py`  
**View:** http://localhost:3000

🚀 **Professional data lineage without rewriting your ETL!**
