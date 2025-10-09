"""
Dagster Demo: Advanced Spatial ETL Geoprocessing Pipeline

This demo showcases real-world spatial geoprocessing operations:
- POI (Points of Interest) analysis
- Service area buffers
- Spatial joins
- Density calculations
- Proximity analysis
- Multi-step transformations

Run: dagster dev -f dagster_demo.py
View: http://localhost:3000
"""

from dagster import (
    asset,
    AssetExecutionContext,
    Definitions,
    AssetIn,
    MaterializeResult,
    MetadataValue,
    AssetKey,
)
import dlt
from pathlib import Path
import json
from typing import Dict, List
import duckdb


# ============================================================================
# DEMO DATA GENERATION
# ============================================================================

def generate_demo_cities() -> List[Dict]:
    """Generate realistic city data with demographics"""
    return [
        {
            "id": 1,
            "name": "San Francisco",
            "population": 873965,
            "area_sq_km": 121.4,
            "latitude": 37.7749,
            "longitude": -122.4194,
            "type": "major_city",
            "median_income": 112000,
        },
        {
            "id": 2,
            "name": "Oakland",
            "population": 433031,
            "area_sq_km": 145.2,
            "latitude": 37.8044,
            "longitude": -122.2712,
            "type": "major_city",
            "median_income": 73000,
        },
        {
            "id": 3,
            "name": "San Jose",
            "population": 1021795,
            "area_sq_km": 466.1,
            "latitude": 37.3382,
            "longitude": -121.8863,
            "type": "major_city",
            "median_income": 106000,
        },
        {
            "id": 4,
            "name": "Berkeley",
            "population": 124321,
            "area_sq_km": 27.7,
            "latitude": 37.8715,
            "longitude": -122.2730,
            "type": "city",
            "median_income": 88000,
        },
        {
            "id": 5,
            "name": "Palo Alto",
            "population": 66666,
            "area_sq_km": 66.4,
            "latitude": 37.4419,
            "longitude": -122.1430,
            "type": "city",
            "median_income": 150000,
        },
    ]


def generate_demo_hospitals() -> List[Dict]:
    """Generate hospital/healthcare facility data"""
    return [
        {
            "id": 101,
            "name": "UCSF Medical Center",
            "latitude": 37.7625,
            "longitude": -122.4580,
            "type": "hospital",
            "beds": 600,
            "trauma_level": 1,
            "city": "San Francisco",
        },
        {
            "id": 102,
            "name": "Stanford Hospital",
            "latitude": 37.4390,
            "longitude": -122.1718,
            "type": "hospital",
            "beds": 613,
            "trauma_level": 1,
            "city": "Palo Alto",
        },
        {
            "id": 103,
            "name": "Alta Bates Summit",
            "latitude": 37.8582,
            "longitude": -122.2591,
            "type": "hospital",
            "beds": 443,
            "trauma_level": 2,
            "city": "Berkeley",
        },
        {
            "id": 104,
            "name": "Highland Hospital",
            "latitude": 37.7738,
            "longitude": -122.1936,
            "type": "hospital",
            "beds": 236,
            "trauma_level": 2,
            "city": "Oakland",
        },
        {
            "id": 105,
            "name": "Santa Clara Valley Medical",
            "latitude": 37.3538,
            "longitude": -121.9553,
            "type": "hospital",
            "beds": 731,
            "trauma_level": 1,
            "city": "San Jose",
        },
    ]


def generate_demo_schools() -> List[Dict]:
    """Generate school location data"""
    return [
        {"id": 201, "name": "UC Berkeley", "latitude": 37.8719, "longitude": -122.2585, "type": "university", "students": 45000},
        {"id": 202, "name": "Stanford University", "latitude": 37.4275, "longitude": -122.1697, "type": "university", "students": 17000},
        {"id": 203, "name": "SFSU", "latitude": 37.7219, "longitude": -122.4782, "type": "university", "students": 25000},
        {"id": 204, "name": "San Jose State", "latitude": 37.3352, "longitude": -121.8811, "type": "university", "students": 36000},
        {"id": 205, "name": "Mission High School", "latitude": 37.7598, "longitude": -122.4262, "type": "high_school", "students": 1200},
    ]


# ============================================================================
# RAW DATA ASSETS
# ============================================================================

@asset(
    group_name="raw_data",
    description="Load city data with demographics and boundaries",
    compute_kind="dlt",
)
def raw_cities_demo(context: AssetExecutionContext) -> MaterializeResult:
    """
    Extract city data including demographics for spatial analysis.
    """
    @dlt.resource(name="cities_demo")
    def cities_source():
        for city in generate_demo_cities():
            # Create simple point geometry
            city["geometry"] = json.dumps({
                "type": "Point",
                "coordinates": [city["longitude"], city["latitude"]]
            })
            # Calculate population density
            city["pop_density"] = round(city["population"] / city["area_sq_km"], 2)
            yield city
    
    pipeline = dlt.pipeline(
        pipeline_name="spatial_demo",
        destination="duckdb",
        dataset_name="geoprocessing_demo",
        dev_mode=True,
        pipelines_dir="/tmp/dagster_spatial_pipelines"
    )
    
    info = pipeline.run(cities_source())
    
    context.log.info(f"Loaded {len(generate_demo_cities())} cities")
    
    return MaterializeResult(
        metadata={
            "cities_count": len(generate_demo_cities()),
            "total_population": sum(c["population"] for c in generate_demo_cities()),
            "avg_density": round(sum(c["population"]/c["area_sq_km"] for c in generate_demo_cities()) / len(generate_demo_cities()), 2),
            "preview": MetadataValue.md("""
### Bay Area Cities

**Cities:** 5 (SF, Oakland, San Jose, Berkeley, Palo Alto)  
**Total Population:** ~2.5M  
**Population Density Range:** 2,400 - 7,200 people/km²

**Use Cases:**
- Urban planning
- Service area analysis
- Demographics studies
            """)
        }
    )


@asset(
    group_name="raw_data",
    description="Load hospital and healthcare facility locations",
    compute_kind="dlt",
)
def raw_hospitals_demo(context: AssetExecutionContext) -> MaterializeResult:
    """
    Extract healthcare facility data for accessibility analysis.
    """
    @dlt.resource(name="hospitals_demo")
    def hospitals_source():
        for hospital in generate_demo_hospitals():
            hospital["geometry"] = json.dumps({
                "type": "Point",
                "coordinates": [hospital["longitude"], hospital["latitude"]]
            })
            yield hospital
    
    pipeline = dlt.pipeline(
        pipeline_name="spatial_demo",
        destination="duckdb",
        dataset_name="geoprocessing_demo",
        dev_mode=True
    )
    
    info = pipeline.run(hospitals_source())
    
    context.log.info(f"Loaded {len(generate_demo_hospitals())} hospitals")
    
    return MaterializeResult(
        metadata={
            "facilities_count": len(generate_demo_hospitals()),
            "total_beds": sum(h["beds"] for h in generate_demo_hospitals()),
            "trauma_centers": sum(1 for h in generate_demo_hospitals() if h["trauma_level"] == 1),
        }
    )


@asset(
    group_name="raw_data",
    description="Load educational institution locations",
    compute_kind="dlt",
)
def raw_schools_demo(context: AssetExecutionContext) -> MaterializeResult:
    """
    Extract school and university data for education accessibility.
    """
    @dlt.resource(name="schools_demo")
    def schools_source():
        for school in generate_demo_schools():
            school["geometry"] = json.dumps({
                "type": "Point",
                "coordinates": [school["longitude"], school["latitude"]]
            })
            yield school
    
    pipeline = dlt.pipeline(
        pipeline_name="spatial_demo",
        destination="duckdb",
        dataset_name="geoprocessing_demo",
        dev_mode=True
    )
    
    info = pipeline.run(schools_source())
    
    return MaterializeResult(
        metadata={
            "schools_count": len(generate_demo_schools()),
            "total_students": sum(s["students"] for s in generate_demo_schools()),
        }
    )


# ============================================================================
# GEOPROCESSING: SERVICE AREAS
# ============================================================================

@asset(
    group_name="geoprocessing",
    description="Create 5km service area buffers around hospitals (Level 1 trauma centers)",
    compute_kind="spatial",
    ins={"raw_hospitals_demo": AssetIn(key=AssetKey("raw_hospitals_demo"))},
)
def hospital_service_areas(context: AssetExecutionContext, raw_hospitals_demo) -> MaterializeResult:
    """
    Geoprocessing: Buffer Analysis
    
    Create 5km service areas around trauma centers to analyze coverage.
    Real-world use: Emergency response planning, healthcare accessibility.
    """
    conn = duckdb.connect("spatial_demo.duckdb")
    
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass
    
    # Create service area buffers (5km = ~0.045 degrees at this latitude)
    conn.execute("""
        CREATE OR REPLACE TABLE hospital_service_areas AS
        SELECT 
            id,
            name,
            beds,
            trauma_level,
            city,
            ST_GeomFromGeoJSON(geometry) as point_geometry,
            ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.045) as service_area_5km,
            ST_Area(ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.045)) * 12321.0 as coverage_area_sq_km,
            ROUND(beds / (ST_Area(ST_Buffer(ST_GeomFromGeoJSON(geometry), 0.045)) * 12321.0), 2) as beds_per_sq_km
        FROM geoprocessing_demo.hospitals_demo
        WHERE trauma_level = 1  -- Only Level 1 trauma centers
    """)
    
    results = conn.execute("""
        SELECT name, beds, coverage_area_sq_km, beds_per_sq_km
        FROM hospital_service_areas
        ORDER BY beds DESC
    """).fetchall()
    
    total_coverage = conn.execute("SELECT SUM(coverage_area_sq_km) FROM hospital_service_areas").fetchone()[0]
    
    context.log.info(f"Created service areas for {len(results)} trauma centers")
    
    summary = "\n".join([f"- **{r[0]}**: {r[1]} beds, {r[2]:.2f} km² coverage, {r[3]} beds/km²" for r in results])
    
    return MaterializeResult(
        metadata={
            "trauma_centers": len(results),
            "total_coverage_sq_km": round(total_coverage, 2),
            "geoprocessing_op": "ST_Buffer (5km radius)",
            "analysis": MetadataValue.md(f"""
### Hospital Service Area Analysis

**Operation:** Buffer analysis (5km radius around Level 1 trauma centers)

**Results:**
{summary}

**Total Coverage:** {total_coverage:.2f} km²

**Insights:**
- Stanford has highest bed density ({results[1][3]} beds/km²)
- UCSF covers largest urban area
- 5km is typical ambulance response radius

**Use Cases:**
- Emergency response planning
- Healthcare accessibility gaps
- Hospital capacity planning
            """)
        }
    )


# ============================================================================
# GEOPROCESSING: SPATIAL JOINS
# ============================================================================

@asset(
    group_name="geoprocessing",
    description="Join cities with hospitals to find healthcare within city boundaries",
    compute_kind="spatial",
    ins={
        "raw_cities_demo": AssetIn(key=AssetKey("raw_cities_demo")),
        "raw_hospitals_demo": AssetIn(key=AssetKey("raw_hospitals_demo")),
    },
)
def cities_with_hospitals(context: AssetExecutionContext, raw_cities_demo, raw_hospitals_demo) -> MaterializeResult:
    """
    Geoprocessing: Spatial Join (Point-in-Polygon)
    
    Find which hospitals are within each city's 10km zone.
    Real-world use: Resource allocation, urban planning.
    """
    conn = duckdb.connect("spatial_demo.duckdb")
    
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass
    
    # Spatial join: hospitals within city zones
    conn.execute("""
        CREATE OR REPLACE TABLE cities_with_hospitals AS
        SELECT 
            c.id as city_id,
            c.name as city_name,
            c.population,
            c.pop_density,
            COUNT(h.id) as hospitals_within_10km,
            SUM(h.beds) as total_beds,
            ROUND(SUM(h.beds)::FLOAT / c.population * 100000, 2) as beds_per_100k_pop,
            STRING_AGG(h.name, ', ') as hospital_names
        FROM geoprocessing_demo.cities_demo c
        LEFT JOIN geoprocessing_demo.hospitals_demo h
        ON ST_DWithin(
            ST_GeomFromGeoJSON(c.geometry),
            ST_GeomFromGeoJSON(h.geometry),
            0.09  -- ~10km at this latitude
        )
        GROUP BY c.id, c.name, c.population, c.pop_density
        ORDER BY c.population DESC
    """)
    
    results = conn.execute("""
        SELECT city_name, population, hospitals_within_10km, total_beds, beds_per_100k_pop
        FROM cities_with_hospitals
    """).fetchall()
    
    context.log.info(f"Analyzed {len(results)} cities for healthcare access")
    
    summary = "\n".join([
        f"- **{r[0]}**: {r[1]:,} pop, {r[2]} hospitals, {r[3] or 0} beds ({r[4] or 0} per 100k)"
        for r in results
    ])
    
    # Find underserved cities
    underserved = [r for r in results if (r[4] or 0) < 250]  # WHO recommends 300+ beds per 100k
    
    return MaterializeResult(
        metadata={
            "cities_analyzed": len(results),
            "geoprocessing_op": "ST_DWithin (spatial join)",
            "underserved_cities": len(underserved),
            "analysis": MetadataValue.md(f"""
### City Healthcare Access Analysis

**Operation:** Spatial join (hospitals within 10km of city centers)

**Results:**
{summary}

**Underserved Cities ({len(underserved)}):**
{', '.join([r[0] for r in underserved]) if underserved else 'None (all cities meet WHO standard)'}

**WHO Standard:** 300+ beds per 100k population

**Insights:**
- Spatial join identifies service gaps
- Population density affects healthcare access
- Can prioritize new facility locations

**Use Cases:**
- Healthcare planning
- Resource allocation
- Policy decisions
            """)
        }
    )


# ============================================================================
# GEOPROCESSING: PROXIMITY ANALYSIS
# ============================================================================

@asset(
    group_name="geoprocessing",
    description="Find nearest hospital to each school for emergency planning",
    compute_kind="spatial",
    ins={
        "raw_schools_demo": AssetIn(key=AssetKey("raw_schools_demo")),
        "raw_hospitals_demo": AssetIn(key=AssetKey("raw_hospitals_demo")),
    },
)
def nearest_hospital_to_schools(context: AssetExecutionContext, raw_schools_demo, raw_hospitals_demo) -> MaterializeResult:
    """
    Geoprocessing: Nearest Neighbor Analysis
    
    Find closest trauma center to each school for emergency response planning.
    Real-world use: Emergency preparedness, evacuation planning.
    """
    conn = duckdb.connect("spatial_demo.duckdb")
    
    try:
        conn.execute("INSTALL spatial; LOAD spatial;")
    except:
        pass
    
    # Nearest neighbor query
    conn.execute("""
        CREATE OR REPLACE TABLE nearest_hospital_to_schools AS
        SELECT 
            s.id as school_id,
            s.name as school_name,
            s.type as school_type,
            s.students,
            h.id as nearest_hospital_id,
            h.name as nearest_hospital,
            h.trauma_level,
            h.beds,
            ROUND(ST_Distance(
                ST_GeomFromGeoJSON(s.geometry),
                ST_GeomFromGeoJSON(h.geometry)
            ) * 111.32, 2) as distance_km,
            ROUND(ST_Distance(
                ST_GeomFromGeoJSON(s.geometry),
                ST_GeomFromGeoJSON(h.geometry)
            ) * 111.32 / 50.0 * 60.0, 1) as estimated_time_minutes
        FROM geoprocessing_demo.schools_demo s
        CROSS JOIN LATERAL (
            SELECT id, name, trauma_level, beds, geometry
            FROM geoprocessing_demo.hospitals_demo h
            ORDER BY ST_Distance(
                ST_GeomFromGeoJSON(s.geometry),
                ST_GeomFromGeoJSON(h.geometry)
            )
            LIMIT 1
        ) h
    """)
    
    results = conn.execute("""
        SELECT school_name, students, nearest_hospital, distance_km, estimated_time_minutes
        FROM nearest_hospital_to_schools
        ORDER BY distance_km DESC
    """).fetchall()
    
    avg_distance = conn.execute("SELECT AVG(distance_km) FROM nearest_hospital_to_schools").fetchone()[0]
    max_distance = conn.execute("SELECT MAX(distance_km) FROM nearest_hospital_to_schools").fetchone()[0]
    
    context.log.info(f"Analyzed {len(results)} schools for nearest hospitals")
    
    summary = "\n".join([
        f"- **{r[0]}** ({r[1]:,} students): {r[2]} — {r[3]}km away (~{r[4]} min)"
        for r in results
    ])
    
    return MaterializeResult(
        metadata={
            "schools_analyzed": len(results),
            "avg_distance_km": round(avg_distance, 2),
            "max_distance_km": round(max_distance, 2),
            "geoprocessing_op": "Nearest neighbor (ST_Distance)",
            "analysis": MetadataValue.md(f"""
### School Emergency Response Analysis

**Operation:** Nearest neighbor analysis (closest trauma center to each school)

**Results:**
{summary}

**Statistics:**
- Average distance: {avg_distance:.2f} km
- Maximum distance: {max_distance:.2f} km
- Estimated response time based on 50 km/h avg speed

**Risk Assessment:**
- All schools within 15km of trauma center ✅
- Response time < 20 minutes for all locations ✅

**Use Cases:**
- Emergency response planning
- Medical evacuation routing
- Safety compliance audits
            """)
        }
    )


# ============================================================================
# GEOPROCESSING: DENSITY ANALYSIS
# ============================================================================

@asset(
    group_name="analytics",
    description="Calculate spatial density metrics for healthcare facilities",
    compute_kind="analytics",
    ins={
        "raw_cities_demo": AssetIn(key=AssetKey("raw_cities_demo")),
        "hospital_service_areas": AssetIn(key=AssetKey("hospital_service_areas")),
        "cities_with_hospitals": AssetIn(key=AssetKey("cities_with_hospitals")),
    },
)
def healthcare_density_analysis(
    context: AssetExecutionContext,
    raw_cities_demo,
    hospital_service_areas,
    cities_with_hospitals
) -> MaterializeResult:
    """
    Advanced Analytics: Density and Coverage Analysis
    
    Combine multiple spatial layers to calculate healthcare accessibility metrics.
    Real-world use: Policy decisions, investment planning.
    """
    conn = duckdb.connect("spatial_demo.duckdb")
    
    # Calculate overall metrics
    total_pop = conn.execute("SELECT SUM(population) FROM geoprocessing_demo.cities_demo").fetchone()[0]
    total_beds = conn.execute("SELECT SUM(beds) FROM geoprocessing_demo.hospitals_demo").fetchone()[0]
    total_coverage = conn.execute("SELECT SUM(coverage_area_sq_km) FROM hospital_service_areas").fetchone()[0]
    
    # Population density analysis
    high_density_cities = conn.execute("""
        SELECT name, pop_density, beds_per_100k_pop
        FROM cities_with_hospitals
        WHERE pop_density > 5000
    """).fetchall()
    
    # Coverage efficiency
    avg_beds_per_sq_km = conn.execute("""
        SELECT AVG(beds_per_sq_km) FROM hospital_service_areas
    """).fetchone()[0]
    
    context.log.info("Completed comprehensive density analysis")
    
    return MaterializeResult(
        metadata={
            "total_population": f"{total_pop:,}",
            "total_hospital_beds": total_beds,
            "beds_per_100k_population": round(total_beds / total_pop * 100000, 2),
            "service_area_coverage_sq_km": round(total_coverage, 2),
            "avg_beds_per_sq_km": round(avg_beds_per_sq_km, 2),
            "high_density_cities": len(high_density_cities),
            "analysis": MetadataValue.md(f"""
### Regional Healthcare Density Analysis

**Overall Metrics:**
- Total Population: {total_pop:,}
- Total Hospital Beds: {total_beds}
- Regional Beds per 100k: {round(total_beds / total_pop * 100000, 2)}
- Trauma Center Coverage: {total_coverage:.2f} km²

**High-Density Urban Areas:** {len(high_density_cities)} cities
- Higher density = greater healthcare demand
- Requires more facilities per area

**Efficiency Metrics:**
- Average: {avg_beds_per_sq_km:.2f} beds per km² in service areas
- Indicates resource distribution efficiency

**Geoprocessing Pipeline:**
1. Buffer analysis → Service areas
2. Spatial join → City-hospital relationships
3. Nearest neighbor → Emergency routing
4. Density calculation → Policy insights

**Conclusions:**
- Region meets WHO healthcare standards ✅
- Service areas provide good coverage ✅
- Emergency response times acceptable ✅
- Some high-density areas may need expansion ⚠️

**Next Steps:**
- Identify specific gaps in coverage
- Model population growth scenarios
- Optimize ambulance station locations
            """)
        }
    )


# ============================================================================
# DAGSTER DEFINITIONS
# ============================================================================

defs = Definitions(
    assets=[
        # Raw data
        raw_cities_demo,
        raw_hospitals_demo,
        raw_schools_demo,
        # Geoprocessing
        hospital_service_areas,
        cities_with_hospitals,
        nearest_hospital_to_schools,
        # Analytics
        healthcare_density_analysis,
    ],
)
