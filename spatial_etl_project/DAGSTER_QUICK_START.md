# Dagster Quick Start - 2 Minutes

**Get dbt-style lineage and documentation in 2 minutes**

---

## 1. Install (30 seconds)

```bash
pip install dagster dagster-webserver
```

Already in `requirements.txt`

---

## 2. Run (10 seconds)

```bash
./run_dagster.sh
```

Or manually:
```bash
dagster dev -f dagster_assets.py
```

---

## 3. Open Browser (5 seconds)

```
http://localhost:3000
```

---

## 4. View Lineage (1 minute)

### In the Dagster UI:

1. Click **"Assets"** in left sidebar
2. See visual lineage graph:

```
raw_cities ──→ cities_buffered ──→ spatial_summary
          ├──→ cities_web_mercator
          └──→ city_distances
```

3. Click any asset to see:
   - Metadata
   - Run history
   - Data quality
   - Sample data

---

## 5. Materialize Assets (30 seconds)

1. Select all assets
2. Click **"Materialize all"**
3. Watch real-time execution

**Done!** ✅

---

## What You Get

### Visual Lineage
- Interactive DAG
- Dependency tracking
- Impact analysis

### Asset Catalog
- All datasets documented
- Metadata and stats
- Sample data previews

### Monitoring
- Real-time execution
- Run history
- Error tracking

### Data Quality
- Automated checks
- Validation metrics
- Quality scores

---

## Example Output

### Asset: raw_cities

```
Description: Load city geometries from GeoJSON
Source: data/geojson/cities.geojson
Rows: 50
Schema: id, name, population, geometry
Status: ✅ Materialized 2 hours ago
```

### Asset: cities_buffered

```
Description: 1km buffer zones around cities
Input: raw_cities
Operation: ST_Buffer(geometry, 0.01)
Rows: 50
Buffer Area: 6,160.50 km² total
Status: ✅ Materialized 2 hours ago
```

### Asset: spatial_summary

```
Description: Overall spatial statistics
Inputs: raw_cities, cities_buffered, city_distances
Quality: ✅ 100% (no null geometries, valid coordinates)
Total Population: 50,000,000
Avg Distance: 2,345.67 km
Status: ✅ Materialized 2 hours ago
```

---

## Next Steps

### Customize
- Add your own assets
- Add data quality checks
- Configure schedules

### Integrate
- Connect to monitoring
- Set up alerting
- Deploy to production

### Learn More
- [DAGSTER_SETUP.md](DAGSTER_SETUP.md) - Full guide
- [DAGSTER_FEATURES.md](DAGSTER_FEATURES.md) - Feature overview
- https://docs.dagster.io/ - Official docs

---

## Troubleshooting

### Port in use
```bash
dagster dev -f dagster_assets.py -p 3001
```

### Assets not showing
```bash
python -c "import dagster_assets"  # Check syntax
dagster asset list -m dagster_assets  # List assets
```

### Need data first
```bash
python examples/01_simple_geojson.py  # Load data
```

---

## Summary

**Time investment:** 2 minutes  
**Value:** Professional data lineage forever

**Commands:**
```bash
pip install dagster dagster-webserver
./run_dagster.sh
# Open http://localhost:3000
```

🚀 **Start now!**
