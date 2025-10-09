# How to Run the Dagster Spatial Demo

**Quick 2-Step Process**

---

## Step 1: Generate Demo Data (5 seconds)

```bash
python demo_geoprocessing.py
```

This creates:
- ✅ `geoprocessing_demo.duckdb` database
- ✅ Tables: cities, hospitals, schools
- ✅ Geoprocessing results
- ✅ GeoJSON exports

**Output:**
```
✅ Loaded 5 cities
✅ Loaded 5 hospitals
✅ Service areas calculated
✅ Spatial join completed
...
```

---

## Step 2: View in Dagster (Interactive)

```bash
dagster dev -f dagster_demo.py
```

**Opens:** http://localhost:3000

---

## What You'll See in Dagster

### 1. Assets Page
- 7 spatial assets
- Visual lineage graph
- Status (materialized/stale)

### 2. Lineage Graph
```
raw_cities ─────┬─→ hospital_service_areas ──┐
raw_hospitals ──┼─→ cities_with_hospitals ────┼─→ healthcare_density
raw_schools ────┴─→ nearest_hospital ─────────┘
```

### 3. Asset Details
Click any asset to see:
- **Metadata** (rows, coverage, statistics)
- **Run history**
- **Sample data previews**
- **Geoprocessing operations**

---

## Materializing Assets

### Option A: Materialize All (Recommended)
1. Click "Assets" in sidebar
2. Select all 7 assets
3. Click "Materialize selected"
4. Watch real-time execution

### Option B: Materialize Individual
1. Click specific asset
2. Click "Materialize"
3. View logs

**Note:** Assets depend on demo database from Step 1

---

## Troubleshooting

### Error: Table does not exist

**Problem:** Demo database not created

**Solution:**
```bash
# Step 1 again
python demo_geoprocessing.py

# Then Step 2
dagster dev -f dagster_demo.py
```

### Error: Port 3000 in use

**Solution:**
```bash
dagster dev -f dagster_demo.py -p 3001
```

### Error: Permission denied

**Solution:**
```bash
chmod -R 755 data/output/
rm -rf /tmp/dagster_spatial_pipelines
```

---

## What Each Asset Shows

### raw_cities
- **Metadata:** 5 cities, 2.5M population
- **Shows:** Demographics, density

### raw_hospitals  
- **Metadata:** 5 hospitals, 2,623 beds
- **Shows:** Trauma levels, capacity

### raw_schools
- **Metadata:** 5 schools, 123K students
- **Shows:** University and high school data

### hospital_service_areas
- **Operation:** Buffer analysis (5km)
- **Shows:** 233.64 km² coverage
- **Insight:** Beds per km² distribution

### cities_with_hospitals
- **Operation:** Spatial join (10km)
- **Shows:** Healthcare accessibility
- **Insight:** 3 underserved cities

### nearest_hospital_to_schools
- **Operation:** Nearest neighbor
- **Shows:** 4.78 km avg distance
- **Insight:** Emergency response times

### healthcare_density_analysis
- **Operation:** Aggregate statistics
- **Shows:** Regional metrics
- **Insight:** 104 beds/100k (below WHO standard)

---

## Expected Results

### Terminal (Step 1):
```
================================================================================
GEOPROCESSING PIPELINE SUMMARY
================================================================================

✅ Operations Completed:
  1. Data Loading (cities + hospitals)
  2. Buffer Analysis (5km service areas)
  3. Spatial Join (hospital accessibility)
  4. Nearest Neighbor (emergency routing)
  5. Density Analysis (regional metrics)
  6. Data Export (GeoJSON + JSON)

📊 Key Insights:
  • 5 cities analyzed
  • Regional healthcare capacity: 104 beds/100k ⚠️
  • Average emergency response distance: 4.78 km
  • Service area coverage: 233.64 km²
```

### Dagster UI (Step 2):
- Visual DAG with 7 nodes
- Green checkmarks (all materialized)
- Interactive metadata panels
- Sample data previews

---

## Complete Workflow

```bash
# 1. Clean start
rm -f geoprocessing_demo.duckdb

# 2. Generate data
python demo_geoprocessing.py
# Output: ✅ 6 operations completed

# 3. View in Dagster
dagster dev -f dagster_demo.py
# Opens: http://localhost:3000

# 4. Explore
# - Click "Assets"
# - View lineage graph
# - Click individual assets
# - Read metadata
```

---

## Advanced Usage

### Re-run Analysis
```bash
# Regenerate with fresh data
python demo_geoprocessing.py

# Refresh Dagster
# Assets will show as "stale"
# Click "Materialize" to update
```

### Export New Formats
Edit `demo_geoprocessing.py` to add:
```python
# Export to CSV
conn.execute("COPY service_areas TO 'service_areas.csv'")

# Export to Parquet
conn.execute("COPY cities TO 'cities.parquet'")
```

### Add Custom Assets
Edit `dagster_demo.py`:
```python
@asset(
    deps=[hospital_service_areas],
)
def my_custom_analysis(context):
    conn = duckdb.connect("geoprocessing_demo.duckdb")
    # Your analysis here
    return MaterializeResult(...)
```

---

## Summary

✅ **Step 1:** `python demo_geoprocessing.py` (creates data)  
✅ **Step 2:** `dagster dev -f dagster_demo.py` (visualize)

**Result:** Professional spatial ETL with visual lineage! 🚀

---

**Total Time:** 2 minutes  
**Files Created:** Database + GeoJSON + JSON  
**Features:** 6 geoprocessing operations + visual lineage
