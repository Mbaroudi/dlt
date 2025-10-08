# Dagster Features for Spatial ETL

**What you get: dbt-style lineage and documentation WITHOUT changing your dlt pipelines**

---

## Visual Lineage Graph

```
┌─────────────────────────────────────────────────────────────────┐
│                    Dagster Asset Lineage                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│   raw_cities ──────┬──→ cities_buffered ──────┐                │
│   (GeoJSON)        │                           │                │
│                    │                           ├──→ spatial_    │
│                    ├──→ cities_web_mercator   │    summary     │
│                    │    (CRS Transform)        │    (Stats)     │
│                    │                           │                │
│                    └──→ city_distances ────────┘                │
│                         (Distance Matrix)                       │
│                                                                 │
│   raw_countries                                                 │
│   (Shapefile)                                                   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**Interactive Features:**
- Click nodes to see details
- Trace upstream/downstream dependencies  
- See which assets are stale
- Materialize with one click

---

## Asset Catalog

### Each asset shows:

```
┌─────────────────────────────────────────────────────────────────┐
│ Asset: raw_cities                                        [✓]    │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│ Description:                                                    │
│   Load city geometries from GeoJSON files using dlt pipeline   │
│                                                                 │
│ Metadata:                                                       │
│   • Rows loaded: 50                                            │
│   • Source: data/geojson/cities.geojson                        │
│   • Destination: DuckDB spatial_examples.cities                │
│   • Schema: id, name, population, geometry, lat, lon           │
│                                                                 │
│ Last materialized: 2 hours ago                                 │
│ Compute kind: dlt                                              │
│ Group: raw_data                                                │
│                                                                 │
│ [Materialize] [View Code] [View Lineage]                      │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Real-Time Monitoring

### Pipeline Execution View:

```
┌─────────────────────────────────────────────────────────────────┐
│ Run: spatial_refresh_2025_01_15_14_30                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│ ✓ raw_cities              [2.3s] 50 rows loaded                │
│ ✓ raw_countries           [3.1s] 177 rows loaded               │
│ → cities_buffered         [running...]                         │
│ ⏸ cities_web_mercator     [pending]                            │
│ ⏸ city_distances          [pending]                            │
│ ⏸ spatial_summary         [pending]                            │
│                                                                 │
│ Progress: 33% | Elapsed: 5.4s                                  │
│                                                                 │
│ Logs:                                                           │
│ [14:30:05] Starting raw_cities materialization...              │
│ [14:30:06] dlt pipeline completed: 50 cities loaded            │
│ [14:30:07] Creating buffer zones (1km radius)...               │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Data Quality Checks

### Built-in Validation:

```python
@asset
def spatial_summary(context, raw_cities, cities_buffered):
    """Data quality summary"""
    
    # Check for null geometries
    null_geoms = count_nulls()
    
    # Check coordinate validity
    invalid_coords = count_invalid_coords()
    
    return MaterializeResult(
        metadata={
            "null_geometries": null_geoms,  # ✅ 0
            "invalid_coords": invalid_coords,  # ✅ 0
            "quality_score": "100%"  # ✅
        }
    )
```

**Shows in UI:**
- ✅ All checks passed
- ⚠️ Warnings for data quality issues
- ❌ Failed validations

---

## Metadata Preview

### Sample Data in UI:

```
┌─────────────────────────────────────────────────────────────────┐
│ cities_buffered - Top Cities                                    │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│ • New York: 8,336,817 pop, 123.45 km² buffer                   │
│ • Los Angeles: 3,979,576 pop, 123.45 km² buffer                │
│ • Chicago: 2,693,976 pop, 123.45 km² buffer                    │
│ • Houston: 2,320,268 pop, 123.45 km² buffer                    │
│ • Phoenix: 1,680,992 pop, 123.45 km² buffer                    │
│                                                                 │
│ Use Cases:                                                      │
│ - Service area analysis                                         │
│ - Proximity queries                                             │
│ - Urban planning                                                │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Impact Analysis

### "What depends on this asset?"

```
┌─────────────────────────────────────────────────────────────────┐
│ Impact Analysis: raw_cities                                     │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│ If you change raw_cities, these assets will be affected:       │
│                                                                 │
│ Direct downstream (3):                                          │
│   → cities_buffered                                             │
│   → cities_web_mercator                                         │
│   → city_distances                                              │
│                                                                 │
│ Indirect downstream (1):                                        │
│   → spatial_summary                                             │
│                                                                 │
│ Total affected: 4 assets                                        │
│                                                                 │
│ [Materialize All] [View Graph]                                 │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Comparison: Before vs After

### Before Dagster:

```bash
$ python examples/01_simple_geojson.py
✓ Pipeline completed

# Questions you can't answer:
- What assets exist?
- What depends on this data?
- When was it last updated?
- What's the data quality?
- How do transformations relate?
```

### After Dagster:

```bash
$ dagster dev -f dagster_assets.py

# Visual UI shows:
✓ Complete asset catalog
✓ Visual lineage graph
✓ Last materialization times
✓ Data quality metrics
✓ Full dependency tree
✓ Run history
✓ Metadata and stats
```

---

## Use Cases

### 1. **Onboarding New Team Members**

"What data do we have?"
→ Browse asset catalog

"How is this data created?"
→ View lineage graph + code

### 2. **Impact Analysis**

"Can I change this source?"
→ See downstream dependencies

"What breaks if I modify this?"
→ View affected assets

### 3. **Debugging**

"Why is this data stale?"
→ Check last run status

"What failed?"
→ View execution logs

### 4. **Documentation**

"What does this dataset contain?"
→ Read metadata and descriptions

"How do I query this?"
→ See SQL examples in metadata

### 5. **Monitoring**

"Is the pipeline running?"
→ Real-time execution view

"When did it last succeed?"
→ Run history timeline

---

## Architecture: dlt + Dagster

```
┌─────────────────────────────────────────────────────────────────┐
│                        Your Workflow                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  1. Write dlt pipelines (Python)                               │
│     ↓                                                           │
│  2. Wrap as Dagster assets                                     │
│     ↓                                                           │
│  3. Run: dagster dev                                           │
│     ↓                                                           │
│  4. View: Lineage + Catalog in browser                        │
│                                                                 │
│  ┌──────────────┐                                              │
│  │ dlt Pipeline │  ← Your ETL logic (unchanged)                │
│  └──────┬───────┘                                              │
│         │                                                       │
│         ↓                                                       │
│  ┌──────────────┐                                              │
│  │   @asset     │  ← Thin Dagster wrapper                     │
│  └──────┬───────┘                                              │
│         │                                                       │
│         ↓                                                       │
│  ┌──────────────┐                                              │
│  │  Dagster UI  │  ← Lineage + Docs (auto-generated)          │
│  └──────────────┘                                              │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**Key Point:** Your dlt code doesn't change!

---

## Quick Start

### 1. Install
```bash
pip install dagster dagster-webserver
```

### 2. Run
```bash
dagster dev -f dagster_assets.py
```

### 3. Open
```
http://localhost:3000
```

### 4. Explore
- Click "Assets" in sidebar
- View lineage graph
- Materialize assets
- Check metadata

---

## Benefits Summary

| Feature | Without Dagster | With Dagster |
|---------|----------------|--------------|
| Lineage | ❌ None | ✅ Visual graph |
| Documentation | 📝 Manual | ✅ Auto-generated |
| Monitoring | 🔍 Logs only | ✅ Real-time UI |
| Impact analysis | ❓ Unknown | ✅ Dependency tree |
| Data quality | ✅ Manual checks | ✅ Automated |
| Metadata | 📄 Code comments | ✅ Rich previews |
| Discovery | 🗂️ File system | ✅ Asset catalog |

---

## Summary

**Dagster gives you:**
- ✅ Professional data engineering practices
- ✅ dbt-style lineage visualization
- ✅ No changes to your dlt pipelines
- ✅ Better collaboration
- ✅ Faster debugging
- ✅ Clear documentation

**Cost:**
- 5 minutes to install
- Wrap existing code as assets
- Run `dagster dev`

**Value:**
- Hours saved onboarding
- Instant impact analysis
- Professional data catalog
- Industry standard tool

---

🚀 **Start now:** `./run_dagster.sh`
