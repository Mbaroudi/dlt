# Dagster Spatial ETL - Troubleshooting Guide

Common issues and solutions when running the Dagster spatial demos.

---

## Issue 1: Permission Denied Error

### Error:
```
PermissionError: [Errno 13] Permission denied: 
'/Users/.../data/output/pipelines/spatial_demo/schemas/.'
```

### Solution:
```bash
# Fix permissions on output directory
chmod -R 755 data/output/

# Or remove and recreate
rm -rf data/output/pipelines
mkdir -p data/output/pipelines
```

### Prevention:
The `dagster_demo.py` now uses `/tmp/dagster_spatial_pipelines` to avoid permission issues.

---

## Issue 2: Port Already in Use

### Error:
```
Error: Port 3000 is already in use
```

### Solution:
```bash
# Use different port
dagster dev -f dagster_demo.py -p 3001

# Or kill existing process
lsof -ti:3000 | xargs kill
```

---

## Issue 3: Module Not Found

### Error:
```
ModuleNotFoundError: No module named 'dagster'
```

### Solution:
```bash
# Install Dagster
pip install dagster dagster-webserver

# Or install from requirements
pip install -r requirements.txt
```

---

## Issue 4: DuckDB Table Not Found

### Error:
```
Catalog Error: Table with name hospitals_demo does not exist!
Did you mean "geoprocessing_demo_20251008074732.hospitals_demo"?
```

### Cause:
dlt creates timestamped schema names when dev_mode=True

### Solution:
**Option A:** Run standalone demo first
```bash
python demo_geoprocessing.py
# Then run Dagster
dagster dev -f dagster_demo.py
```

**Option B:** Materialize assets in order
1. Open Dagster UI: http://localhost:3000
2. Click "Assets" → Select all
3. Click "Materialize selected"

**Option C:** Use fixed database
Update `dagster_demo.py` to point to demo database:
```python
conn = duckdb.connect("geoprocessing_demo.duckdb")
```

---

## Issue 5: Assets Not Showing

### Error:
No assets appear in Dagster UI

### Solution:
```bash
# Check syntax
python dagster_demo.py

# List assets
dagster asset list -m dagster_demo

# Reload Dagster
# Press Ctrl+C and restart
dagster dev -f dagster_demo.py
```

---

## Issue 6: Slow Asset Materialization

### Symptom:
Assets take long time to materialize

### Solution:
```bash
# Check database
ls -lh *.duckdb

# Clean up old databases
rm -f spatial_demo.duckdb geoprocessing_demo.duckdb

# Restart Dagster
dagster dev -f dagster_demo.py
```

---

## Issue 7: Import Errors (dagster_assets.py)

### Error:
```
ImportError: cannot import name 'MaterializeResult' from 'dagster'
```

### Solution:
```bash
# Update Dagster to latest
pip install --upgrade dagster dagster-webserver

# Minimum version: 1.5.0
pip install 'dagster>=1.5.0' 'dagster-webserver>=1.5.0'
```

---

## Issue 8: Spatial Extension Not Loaded

### Error:
```
Catalog Error: Scalar Function with name st_buffer does not exist!
```

### Solution:
Add to asset code:
```python
conn = duckdb.connect("your_database.duckdb")
conn.execute("INSTALL spatial; LOAD spatial;")
```

Already included in `dagster_demo.py` ✅

---

## Issue 9: Context is None Error

### Error:
```
AttributeError: 'NoneType' object has no attribute 'log'
```

### Cause:
Running asset directly instead of through Dagster

### Solution:
**Don't do this:**
```python
result = raw_cities_demo(None)  # Context is None
```

**Do this instead:**
```bash
# Run through Dagster
dagster dev -f dagster_demo.py
# Use UI to materialize
```

**Or for testing:**
```python
from dagster import build_asset_context

context = build_asset_context()
result = raw_cities_demo(context)
```

---

## Issue 10: Database Locked

### Error:
```
DatabaseError: database is locked
```

### Solution:
```bash
# Close all connections
pkill -f duckdb

# Remove lock files
rm -f *.duckdb.wal

# Restart Dagster
dagster dev -f dagster_demo.py
```

---

## Quick Fixes Summary

### Reset Everything:
```bash
# Clean state
rm -rf /tmp/dagster_spatial_pipelines
rm -f *.duckdb *.duckdb.wal
rm -rf data/output/pipelines

# Reinstall
pip install --upgrade dagster dagster-webserver

# Run demo
python demo_geoprocessing.py
dagster dev -f dagster_demo.py
```

### Verify Installation:
```bash
# Check versions
python -c "import dagster; print(dagster.__version__)"
python -c "import dlt; print(dlt.__version__)"
python -c "import duckdb; print(duckdb.__version__)"

# Test imports
python -c "from dagster_demo import raw_cities_demo; print('✅')"
```

### Check Logs:
```bash
# Dagster logs
tail -f $DAGSTER_HOME/logs/*

# Python errors
python dagster_demo.py 2>&1 | grep -i error
```

---

## Still Having Issues?

### Collect Debug Info:
```bash
echo "Python: $(python --version)"
echo "Dagster: $(python -c 'import dagster; print(dagster.__version__)')"
echo "dlt: $(python -c 'import dlt; print(dlt.__version__)')"
echo "DuckDB: $(python -c 'import duckdb; print(duckdb.__version__)')"
echo "OS: $(uname -s)"
echo "Working Dir: $(pwd)"
ls -la *.duckdb 2>/dev/null || echo "No databases found"
```

### Run Minimal Test:
```bash
# Test basic Dagster
python -c "
from dagster import asset, Definitions

@asset
def test_asset():
    return 'Hello'

defs = Definitions(assets=[test_asset])
print('✅ Dagster working')
"

# Test basic dlt
python -c "
import dlt
pipeline = dlt.pipeline('test', destination='duckdb')
print('✅ dlt working')
"

# Test basic DuckDB spatial
python -c "
import duckdb
conn = duckdb.connect(':memory:')
conn.execute('INSTALL spatial; LOAD spatial;')
conn.execute('SELECT ST_Point(1, 2)')
print('✅ DuckDB spatial working')
"
```

---

## Best Practices

### 1. Always Start Clean
```bash
python demo_geoprocessing.py  # Standalone first
dagster dev -f dagster_demo.py  # Then Dagster
```

### 2. Check Permissions
```bash
ls -la data/output/
chmod -R 755 data/output/
```

### 3. Use Separate Databases
```python
# Standalone demo
conn = duckdb.connect("geoprocessing_demo.duckdb")

# Dagster demo  
conn = duckdb.connect("dagster_spatial_demo.duckdb")
```

### 4. Monitor Resources
```bash
# Check disk space
df -h .

# Check running processes
ps aux | grep dagster
```

---

## Getting Help

### Documentation:
- **Dagster:** https://docs.dagster.io/
- **dlt:** https://dlthub.com/docs
- **DuckDB:** https://duckdb.org/docs/

### Quick Reference:
- `DAGSTER_SETUP.md` - Complete setup guide
- `DAGSTER_QUICK_START.md` - 2-minute start
- `DEMO_RESULTS.md` - Expected output

---

## Success Criteria

You know it's working when:

✅ `python demo_geoprocessing.py` completes in ~5 seconds  
✅ `dagster dev -f dagster_demo.py` starts without errors  
✅ http://localhost:3000 shows Dagster UI  
✅ Assets page shows 7 assets  
✅ Lineage graph is interactive  
✅ Materializing assets succeeds  

---

**Most Common Fix:** Clean state + fresh start
```bash
rm -rf /tmp/dagster_spatial_pipelines *.duckdb *.wal
python demo_geoprocessing.py
dagster dev -f dagster_demo.py
```
