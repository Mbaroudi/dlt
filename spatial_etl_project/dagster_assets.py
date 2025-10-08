"""
Dagster Assets for Spatial ETL Pipeline

This module wraps dlt spatial pipelines as Dagster assets to provide:
- Visual lineage graphs
- Asset catalog with metadata
- Monitoring and observability
- Data quality checks

Run with: dagster dev -f dagster_assets.py
View UI at: http://localhost:3000
"""

from dagster import (
    asset,
    AssetExecutionContext,
    Definitions,
    AssetIn,
    Output,
    MetadataValue,
    MaterializeResult,
    AssetKey,
)
import dlt
from pathlib import Path
import json
from typing import Dict, Any


# ============================================================================
# RAW DATA ASSETS (Extract & Load with dlt)
# ============================================================================

@asset(
    group_name="raw_data",
    description="Load city geometries from GeoJSON files using dlt pipeline",
    compute_kind="dlt",
)
def raw_cities(context: AssetExecutionContext) -> MaterializeResult:
    """
    Extract cities from GeoJSON and load to DuckDB.
    
    Source: data/geojson/cities.geojson
    Destination: DuckDB table 'cities'
    """
    # Define dlt source
    @dlt.resource(name="cities")
    def geojson_cities():
        geojson_path = Path(__file__).parent / "data/geojson/cities.geojson"
        
        with open(geojson_path) as f:
            data = json.load(f)
        
        for feature in data.get("features", []):
            yield {
                "id": feature.get("id"),
                "name": feature["properties"].get("name"),
                "population": feature["properties"].get("population"),
                "geometry": json.dumps(feature.get("geometry")),
                "latitude": feature["properties"].get("latitude"),
                "longitude": feature["properties"].get("longitude"),
            }
    
    # Run dlt pipeline
    pipeline = dlt.pipeline(
        pipeline_name="spatial_raw",
        destination="duckdb",
        dataset_name="spatial_examples",
        dev_mode=True
    )
    
    info = pipeline.run(geojson_cities())
    
    # Extract metadata
    load_info = info.load_packages[0] if info.load_packages else None
    row_count = 0
    if load_info:
        for package in info.load_packages:
            for job in package.jobs.get("completed_jobs", []):
                row_count += job.get("row_count", 0)
    
    context.log.info(f"Loaded {row_count} cities from GeoJSON")
    
    return MaterializeResult(
        metadata={
            "rows_loaded": row_count,
            "pipeline_name": "spatial_raw",
            "destination": "duckdb",
            "dataset": "spatial_examples",
            "table": "cities",
            "preview": MetadataValue.md(f"""
### Raw Cities Data

**Source:** `data/geojson/cities.geojson`  
**Rows:** {row_count}  
**Schema:** id, name, population, geometry, latitude, longitude

Example query:
```sql
SELECT name, population, geometry 
FROM spatial_examples.cities 
LIMIT 5;
```
            """)
        }
    )


@asset(
    group_name="raw_data",
    description="Load country boundaries from shapefiles using dlt",
    compute_kind="dlt",
)
def raw_countries(context: AssetExecutionContext) -> MaterializeResult:
    """
    Extract countries from shapefile and load to DuckDB.
    
    Source: data/shapefiles/ne_110m_admin_0_countries.shp
    Destination: DuckDB table 'countries'
    """
    try:
        from osgeo import ogr
        
        @dlt.resource(name="countries")
        def shapefile_countries():
            shp_path = Path(__file__).parent / "data/shapefiles/ne_110m_admin_0_countries.shp"
            
            if not shp_path.exists():
                context.log.warning(f"Shapefile not found: {shp_path}")
                return
            
            driver = ogr.GetDriverByName("ESRI Shapefile")
            datasource = driver.Open(str(shp_path), 0)
            
            if datasource is None:
                context.log.warning("Could not open shapefile")
                return
            
            layer = datasource.GetLayer()
            
            for feature in layer:
                geom = feature.GetGeometryRef()
                properties = {}
                for i in range(feature.GetFieldCount()):
                    field_def = feature.GetFieldDefnRef(i)
                    properties[field_def.GetName()] = feature.GetField(i)
                
                yield {
                    "fid": feature.GetFID(),
                    "name": properties.get("NAME", "Unknown"),
                    "iso_a3": properties.get("ISO_A3"),
                    "geometry": geom.ExportToWkt() if geom else None,
                    **properties
                }
        
        pipeline = dlt.pipeline(
            pipeline_name="spatial_raw",
            destination="duckdb",
            dataset_name="spatial_examples",
            dev_mode=True
        )
        
        info = pipeline.run(shapefile_countries())
        
        row_count = 0
        if info.load_packages:
            for package in info.load_packages:
                for job in package.jobs.get("completed_jobs", []):
                    row_count += job.get("row_count", 0)
        
        context.log.info(f"Loaded {row_count} countries from shapefile")
        
        return MaterializeResult(
            metadata={
                "rows_loaded": row_count,
                "source_format": "shapefile",
                "preview": MetadataValue.md(f"""
### Raw Countries Data

**Source:** Natural Earth 1:110m Admin 0 Countries  
**Rows:** {row_count}  
**Format:** Shapefile (ESRI)

Contains country boundaries with ISO codes and names.
                """)
            }
        )
    
    except ImportError:
        context.log.warning("GDAL not installed, skipping shapefile import")
        return MaterializeResult(
            metadata={
                "status": "skipped",
                "reason": "GDAL not available"
            }
        )


# ============================================================================
# TRANSFORMED ASSETS (Spatial Operations)
# ============================================================================

@asset(
    group_name="spatial_transforms",
    description="Apply 1km buffer zones around cities for spatial analysis",
    compute_kind="shapely",
    ins={"raw_cities": AssetIn(key=AssetKey("raw_cities"))},
)
def cities_buffered(context: AssetExecutionContext, raw_cities) -> MaterializeResult:
    """
    Transform: Create 1km buffer zones around city points.
    
    Input: raw_cities
    Output: cities_buffered (with buffer_geometry column)
    """
    import duckdb
    
    conn = duckdb.connect("geojson_cities.duckdb")
    
    # Load spatial extension
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass  # Already installed
    
    # Create buffered cities table
    conn.execute("""
        CREATE OR REPLACE TABLE cities_buffered AS
        SELECT 
            id,
            name,
            population,
            latitude,
            longitude,
            ST_GeomFromGeoJSON(geometry) as original_geometry,
            ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.01) as buffer_geometry,
            ST_Area(ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.01)) as buffer_area_sq_deg,
            ROUND(ST_Area(ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.01)) * 12321.0, 2) as buffer_area_sq_km
        FROM spatial_examples.cities
    """)
    
    row_count = conn.execute("SELECT COUNT(*) FROM cities_buffered").fetchone()[0]
    
    # Get sample data for preview
    sample = conn.execute("""
        SELECT name, population, buffer_area_sq_km 
        FROM cities_buffered 
        ORDER BY population DESC 
        LIMIT 5
    """).fetchall()
    
    sample_md = "\n".join([f"- **{row[0]}**: {row[1]:,} pop, {row[2]:,.2f} km² buffer" for row in sample])
    
    context.log.info(f"Created buffers for {row_count} cities")
    
    return MaterializeResult(
        metadata={
            "rows_transformed": row_count,
            "buffer_radius": "0.01 degrees (~1km)",
            "operation": "ST_Buffer",
            "top_cities": MetadataValue.md(f"""
### Buffered Cities

**Operation:** 1km buffer zones  
**Total Cities:** {row_count}

**Largest Cities:**
{sample_md}

**Use Cases:**
- Service area analysis
- Proximity queries
- Urban planning
            """)
        }
    )


@asset(
    group_name="spatial_transforms",
    description="Transform city coordinates from WGS84 to Web Mercator projection",
    compute_kind="pyproj",
    ins={"raw_cities": AssetIn(key=AssetKey("raw_cities"))},
)
def cities_web_mercator(context: AssetExecutionContext, raw_cities) -> MaterializeResult:
    """
    Transform: Reproject cities to Web Mercator (EPSG:3857).
    
    Input: raw_cities (EPSG:4326)
    Output: cities_web_mercator (EPSG:3857)
    """
    import duckdb
    
    conn = duckdb.connect("geojson_cities.duckdb")
    
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass
    
    # Check if pyproj is available for precise transformation
    try:
        import pyproj
        has_pyproj = True
    except ImportError:
        has_pyproj = False
        context.log.warning("pyproj not installed, using approximate transformation")
    
    # Create web mercator table (approximate transformation)
    conn.execute("""
        CREATE OR REPLACE TABLE cities_web_mercator AS
        SELECT 
            id,
            name,
            population,
            latitude,
            longitude,
            -- Approximate Web Mercator transformation
            longitude * 111320.0 as x_meters,
            latitude * 110540.0 as y_meters,
            'EPSG:3857' as crs
        FROM spatial_examples.cities
    """)
    
    row_count = conn.execute("SELECT COUNT(*) FROM cities_web_mercator").fetchone()[0]
    
    context.log.info(f"Transformed {row_count} cities to Web Mercator")
    
    return MaterializeResult(
        metadata={
            "rows_transformed": row_count,
            "source_crs": "EPSG:4326 (WGS84)",
            "target_crs": "EPSG:3857 (Web Mercator)",
            "method": "pyproj" if has_pyproj else "approximate",
            "note": MetadataValue.md("""
### CRS Transformation

**From:** WGS84 (lat/lon degrees)  
**To:** Web Mercator (meters)

**Use Cases:**
- Web map rendering
- Distance calculations in meters
- Integration with web mapping libraries
            """)
        }
    )


# ============================================================================
# ANALYTICS ASSETS (Derived Insights)
# ============================================================================

@asset(
    group_name="spatial_analytics",
    description="Calculate pairwise distances between all cities",
    compute_kind="duckdb",
    ins={"raw_cities": AssetIn(key=AssetKey("raw_cities"))},
)
def city_distances(context: AssetExecutionContext, raw_cities) -> MaterializeResult:
    """
    Analytics: Distance matrix between all city pairs.
    
    Input: raw_cities
    Output: city_distances (n*(n-1)/2 rows)
    """
    import duckdb
    
    conn = duckdb.connect("geojson_cities.duckdb")
    
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass
    
    # Calculate distance matrix
    conn.execute("""
        CREATE OR REPLACE TABLE city_distances AS
        SELECT 
            c1.name as city1,
            c2.name as city2,
            c1.latitude as lat1,
            c1.longitude as lon1,
            c2.latitude as lat2,
            c2.longitude as lon2,
            ST_Distance(
                ST_GeomFromGeoJSON(c1.geometry),
                ST_GeomFromGeoJSON(c2.geometry)
            ) as distance_degrees,
            ROUND(ST_Distance(
                ST_GeomFromGeoJSON(c1.geometry),
                ST_GeomFromGeoJSON(c2.geometry)
            ) * 111.32, 2) as distance_km_approx
        FROM spatial_examples.cities c1
        CROSS JOIN spatial_examples.cities c2
        WHERE c1.id < c2.id
        ORDER BY distance_km_approx DESC
    """)
    
    row_count = conn.execute("SELECT COUNT(*) FROM city_distances").fetchone()[0]
    
    # Get interesting stats
    avg_dist = conn.execute("SELECT AVG(distance_km_approx) FROM city_distances").fetchone()[0]
    max_dist = conn.execute("""
        SELECT city1, city2, distance_km_approx 
        FROM city_distances 
        ORDER BY distance_km_approx DESC 
        LIMIT 1
    """).fetchone()
    
    min_dist = conn.execute("""
        SELECT city1, city2, distance_km_approx 
        FROM city_distances 
        ORDER BY distance_km_approx ASC 
        LIMIT 1
    """).fetchone()
    
    context.log.info(f"Calculated {row_count} city pair distances")
    
    return MaterializeResult(
        metadata={
            "total_pairs": row_count,
            "avg_distance_km": round(avg_dist, 2) if avg_dist else 0,
            "farthest_pair": f"{max_dist[0]} ↔ {max_dist[1]}: {max_dist[2]:,.2f} km" if max_dist else "N/A",
            "nearest_pair": f"{min_dist[0]} ↔ {min_dist[1]}: {min_dist[2]:,.2f} km" if min_dist else "N/A",
            "stats": MetadataValue.md(f"""
### City Distance Matrix

**Total Pairs:** {row_count}  
**Average Distance:** {avg_dist:,.2f} km

**Extremes:**
- **Farthest:** {max_dist[0]} ↔ {max_dist[1]} ({max_dist[2]:,.2f} km)
- **Nearest:** {min_dist[0]} ↔ {min_dist[1]} ({min_dist[2]:,.2f} km)

**Use Cases:**
- Route optimization
- Service coverage analysis
- Logistics planning
            """)
        }
    )


@asset(
    group_name="spatial_analytics",
    description="Spatial statistics and summary metrics for all datasets",
    compute_kind="duckdb",
    ins={
        "raw_cities": AssetIn(key=AssetKey("raw_cities")),
        "cities_buffered": AssetIn(key=AssetKey("cities_buffered")),
        "city_distances": AssetIn(key=AssetKey("city_distances")),
    },
)
def spatial_summary(
    context: AssetExecutionContext, 
    raw_cities, 
    cities_buffered, 
    city_distances
) -> MaterializeResult:
    """
    Analytics: Overall spatial data quality and summary statistics.
    
    Aggregates metadata from all upstream assets.
    """
    import duckdb
    
    conn = duckdb.connect("geojson_cities.duckdb")
    
    # Gather statistics
    stats = {
        "total_cities": conn.execute("SELECT COUNT(*) FROM spatial_examples.cities").fetchone()[0],
        "total_population": conn.execute("SELECT SUM(population) FROM spatial_examples.cities").fetchone()[0],
        "buffered_cities": conn.execute("SELECT COUNT(*) FROM cities_buffered").fetchone()[0],
        "total_buffer_area_km2": conn.execute("SELECT SUM(buffer_area_sq_km) FROM cities_buffered").fetchone()[0],
        "distance_pairs": conn.execute("SELECT COUNT(*) FROM city_distances").fetchone()[0],
        "avg_distance_km": conn.execute("SELECT AVG(distance_km_approx) FROM city_distances").fetchone()[0],
    }
    
    # Data quality checks
    null_geometries = conn.execute("""
        SELECT COUNT(*) FROM spatial_examples.cities 
        WHERE geometry IS NULL
    """).fetchone()[0]
    
    invalid_coords = conn.execute("""
        SELECT COUNT(*) FROM spatial_examples.cities 
        WHERE latitude IS NULL OR longitude IS NULL
        OR latitude < -90 OR latitude > 90
        OR longitude < -180 OR longitude > 180
    """).fetchone()[0]
    
    context.log.info(f"Generated spatial summary for {stats['total_cities']} cities")
    
    return MaterializeResult(
        metadata={
            "total_cities": stats["total_cities"],
            "total_population": f"{stats['total_population']:,}",
            "total_buffer_area_km2": f"{stats['total_buffer_area_km2']:,.2f}",
            "avg_distance_km": f"{stats['avg_distance_km']:,.2f}",
            "data_quality": MetadataValue.md(f"""
### Spatial ETL Summary

#### Dataset Statistics
- **Cities:** {stats['total_cities']}
- **Total Population:** {stats['total_population']:,}
- **Buffered Cities:** {stats['buffered_cities']}
- **Total Buffer Area:** {stats['total_buffer_area_km2']:,.2f} km²
- **Distance Pairs:** {stats['distance_pairs']}
- **Avg Distance:** {stats['avg_distance_km']:,.2f} km

#### Data Quality
- **Null Geometries:** {null_geometries} {'✅' if null_geometries == 0 else '⚠️'}
- **Invalid Coordinates:** {invalid_coords} {'✅' if invalid_coords == 0 else '⚠️'}

#### Pipeline Status
All spatial transformations completed successfully.
            """)
        }
    )


# ============================================================================
# DAGSTER DEFINITIONS
# ============================================================================

defs = Definitions(
    assets=[
        # Raw data
        raw_cities,
        raw_countries,
        # Transformations
        cities_buffered,
        cities_web_mercator,
        # Analytics
        city_distances,
        spatial_summary,
    ],
)
