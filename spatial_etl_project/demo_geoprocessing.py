"""
Spatial ETL Geoprocessing Demo (Standalone)

Demonstrates real-world spatial operations:
- Service area buffers
- Spatial joins  
- Nearest neighbor analysis
- Density calculations

Run: python demo_geoprocessing.py
"""

import duckdb
import json
from typing import List, Dict

# Initialize DuckDB with spatial extension
conn = duckdb.connect("geoprocessing_demo.duckdb")
conn.execute("INSTALL spatial; LOAD spatial;")

print("=" * 80)
print("SPATIAL ETL GEOPROCESSING DEMO")
print("=" * 80)
print()

# ============================================================================
# STEP 1: Load Raw Data
# ============================================================================

print("📊 Step 1: Loading raw spatial data...")
print()

# Cities data
cities = [
    {"id": 1, "name": "San Francisco", "pop": 873965, "lat": 37.7749, "lon": -122.4194},
    {"id": 2, "name": "Oakland", "pop": 433031, "lat": 37.8044, "lon": -122.2712},
    {"id": 3, "name": "San Jose", "pop": 1021795, "lat": 37.3382, "lon": -121.8863},
    {"id": 4, "name": "Berkeley", "pop": 124321, "lat": 37.8715, "lon": -122.2730},
    {"id": 5, "name": "Palo Alto", "pop": 66666, "lat": 37.4419, "lon": -122.1430},
]

conn.execute("""
    CREATE OR REPLACE TABLE cities AS
    SELECT 
        id,
        name,
        pop as population,
        lat as latitude,
        lon as longitude,
        ST_Point(lon, lat) as geometry
    FROM (VALUES
        (1, 'San Francisco', 873965, 37.7749, -122.4194),
        (2, 'Oakland', 433031, 37.8044, -122.2712),
        (3, 'San Jose', 1021795, 37.3382, -121.8863),
        (4, 'Berkeley', 124321, 37.8715, -122.2730),
        (5, 'Palo Alto', 66666, 37.4419, -122.1430)
    ) t(id, name, pop, lat, lon)
""")

# Hospitals data
conn.execute("""
    CREATE OR REPLACE TABLE hospitals AS
    SELECT 
        id,
        name,
        beds,
        trauma_level,
        lat as latitude,
        lon as longitude,
        ST_Point(lon, lat) as geometry
    FROM (VALUES
        (101, 'UCSF Medical Center', 600, 1, 37.7625, -122.4580),
        (102, 'Stanford Hospital', 613, 1, 37.4390, -122.1718),
        (103, 'Alta Bates Summit', 443, 2, 37.8582, -122.2591),
        (104, 'Highland Hospital', 236, 2, 37.7738, -122.1936),
        (105, 'Santa Clara Valley Medical', 731, 1, 37.3538, -121.9553)
    ) t(id, name, beds, trauma_level, lat, lon)
""")

print(f"✅ Loaded {conn.execute('SELECT COUNT(*) FROM cities').fetchone()[0]} cities")
print(f"✅ Loaded {conn.execute('SELECT COUNT(*) FROM hospitals').fetchone()[0]} hospitals")
print()

# ============================================================================
# STEP 2: Geoprocessing - Service Area Buffers
# ============================================================================

print("🗺️  Step 2: Creating service area buffers (5km around trauma centers)...")
print()

conn.execute("""
    CREATE OR REPLACE TABLE service_areas AS
    SELECT 
        id,
        name,
        beds,
        trauma_level,
        geometry as point_geometry,
        ST_Buffer(geometry, 0.045) as service_area_5km,
        ROUND(ST_Area(ST_Buffer(geometry, 0.045)) * 12321.0, 2) as coverage_sq_km,
        ROUND(beds / (ST_Area(ST_Buffer(geometry, 0.045)) * 12321.0), 2) as beds_per_sq_km
    FROM hospitals
    WHERE trauma_level = 1
""")

results = conn.execute("""
    SELECT name, beds, coverage_sq_km, beds_per_sq_km
    FROM service_areas
    ORDER BY beds DESC
""").fetchall()

print("Results:")
for r in results:
    print(f"  • {r[0]}: {r[1]} beds, {r[2]} km² coverage, {r[3]} beds/km²")
print()

total_coverage = conn.execute("SELECT SUM(coverage_sq_km) FROM service_areas").fetchone()[0]
print(f"📊 Total service area coverage: {total_coverage:.2f} km²")
print()

# ============================================================================
# STEP 3: Geoprocessing - Spatial Join
# ============================================================================

print("🔗 Step 3: Spatial join (hospitals within 10km of each city)...")
print()

conn.execute("""
    CREATE OR REPLACE TABLE cities_with_hospitals AS
    SELECT 
        c.id as city_id,
        c.name as city_name,
        c.population,
        COUNT(h.id) as hospitals_within_10km,
        SUM(h.beds) as total_beds,
        ROUND(SUM(h.beds)::FLOAT / c.population * 100000, 2) as beds_per_100k
    FROM cities c
    LEFT JOIN hospitals h
    ON ST_DWithin(c.geometry, h.geometry, 0.09)
    GROUP BY c.id, c.name, c.population
    ORDER BY c.population DESC
""")

results = conn.execute("""
    SELECT city_name, population, hospitals_within_10km, total_beds, beds_per_100k
    FROM cities_with_hospitals
""").fetchall()

print("Results:")
for r in results:
    status = "✅" if (r[4] or 0) >= 250 else "⚠️"
    print(f"  {status} {r[0]}: {r[1]:,} pop, {r[2]} hospitals, {r[3] or 0} beds ({r[4] or 0} per 100k)")
print()

print("📊 WHO recommends 300+ beds per 100k population")
print()

# ============================================================================
# STEP 4: Geoprocessing - Nearest Neighbor
# ============================================================================

print("🎯 Step 4: Nearest neighbor analysis (closest hospital to each city)...")
print()

conn.execute("""
    CREATE OR REPLACE TABLE nearest_hospitals AS
    SELECT 
        c.id as city_id,
        c.name as city_name,
        h.id as hospital_id,
        h.name as hospital_name,
        h.trauma_level,
        ROUND(ST_Distance(c.geometry, h.geometry) * 111.32, 2) as distance_km,
        ROUND(ST_Distance(c.geometry, h.geometry) * 111.32 / 50.0 * 60.0, 1) as travel_time_min
    FROM cities c
    CROSS JOIN LATERAL (
        SELECT id, name, trauma_level, geometry
        FROM hospitals
        ORDER BY ST_Distance(c.geometry, geometry)
        LIMIT 1
    ) h
""")

results = conn.execute("""
    SELECT city_name, hospital_name, trauma_level, distance_km, travel_time_min
    FROM nearest_hospitals
    ORDER BY distance_km DESC
""").fetchall()

print("Results:")
for r in results:
    print(f"  • {r[0]} → {r[1]} (Level {r[2]}): {r[3]} km (~{r[4]} min)")
print()

avg_dist = conn.execute("SELECT AVG(distance_km) FROM nearest_hospitals").fetchone()[0]
print(f"📊 Average distance to nearest hospital: {avg_dist:.2f} km")
print()

# ============================================================================
# STEP 5: Advanced Analytics - Density Analysis
# ============================================================================

print("📈 Step 5: Healthcare density analysis...")
print()

# Overall metrics
total_pop = conn.execute("SELECT SUM(population) FROM cities").fetchone()[0]
total_beds = conn.execute("SELECT SUM(beds) FROM hospitals").fetchone()[0]
regional_beds_per_100k = total_beds / total_pop * 100000

print(f"Regional Statistics:")
print(f"  • Total Population: {total_pop:,}")
print(f"  • Total Hospital Beds: {total_beds}")
print(f"  • Regional Beds per 100k: {regional_beds_per_100k:.2f}")
print(f"  • Service Area Coverage: {total_coverage:.2f} km²")
print()

# Identify gaps
underserved = conn.execute("""
    SELECT city_name, beds_per_100k
    FROM cities_with_hospitals
    WHERE beds_per_100k < 250
    ORDER BY beds_per_100k
""").fetchall()

if underserved:
    print("⚠️  Underserved Cities (< 250 beds per 100k):")
    for city in underserved:
        print(f"  • {city[0]}: {city[1]} beds per 100k")
else:
    print("✅ All cities meet minimum healthcare standards")
print()

# ============================================================================
# STEP 6: Visualization Data Export
# ============================================================================

print("💾 Step 6: Exporting results for visualization...")
print()

# Export service areas as GeoJSON
service_areas_geojson = conn.execute("""
    SELECT JSON_OBJECT(
        'type', 'FeatureCollection',
        'features', JSON_GROUP_ARRAY(
            JSON_OBJECT(
                'type', 'Feature',
                'properties', JSON_OBJECT('name', name, 'beds', beds),
                'geometry', ST_AsGeoJSON(service_area_5km)
            )
        )
    )
    FROM service_areas
""").fetchone()[0]

with open("service_areas.geojson", "w") as f:
    f.write(service_areas_geojson)
print("✅ Saved service_areas.geojson")

# Export city-hospital connections
connections = conn.execute("""
    SELECT 
        c.name as city,
        h.name as hospital,
        ROUND(ST_Distance(c.geometry, h.geometry) * 111.32, 2) as distance_km
    FROM cities c
    CROSS JOIN LATERAL (
        SELECT name, geometry FROM hospitals ORDER BY ST_Distance(c.geometry, geometry) LIMIT 1
    ) h
""").fetchall()

with open("city_hospital_connections.json", "w") as f:
    json.dump([{
        "city": c[0],
        "hospital": c[1],
        "distance_km": c[2]
    } for c in connections], f, indent=2)
print("✅ Saved city_hospital_connections.json")
print()

# ============================================================================
# SUMMARY
# ============================================================================

print("=" * 80)
print("GEOPROCESSING PIPELINE SUMMARY")
print("=" * 80)
print()

print("✅ Operations Completed:")
print("  1. Data Loading (cities + hospitals)")
print("  2. Buffer Analysis (5km service areas)")
print("  3. Spatial Join (hospital accessibility)")
print("  4. Nearest Neighbor (emergency routing)")
print("  5. Density Analysis (regional metrics)")
print("  6. Data Export (GeoJSON + JSON)")
print()

print("📊 Key Insights:")
print(f"  • {len(results)} cities analyzed")
print(f"  • Regional healthcare capacity: {regional_beds_per_100k:.0f} beds/100k {'✅' if regional_beds_per_100k >= 300 else '⚠️'}")
print(f"  • Average emergency response distance: {avg_dist:.2f} km")
print(f"  • Service area coverage: {total_coverage:.2f} km²")
print()

print("🗂️  Database: geoprocessing_demo.duckdb")
print("📁 Outputs:")
print("  • service_areas.geojson")
print("  • city_hospital_connections.json")
print()

print("🚀 Next Step: Run Dagster for visual lineage!")
print("   dagster dev -f dagster_demo.py")
print()

print("=" * 80)
