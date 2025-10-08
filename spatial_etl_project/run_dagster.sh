#!/bin/bash
# Quick start script for Dagster lineage visualization

set -e

echo "================================================================================"
echo "Dagster Spatial ETL Lineage & Documentation"
echo "================================================================================"
echo ""

# Check if dagster is installed
if ! python -c "import dagster" 2>/dev/null; then
    echo "⚠️  Dagster not installed. Installing now..."
    pip install dagster dagster-webserver
    echo ""
fi

# Check if data exists
if [ ! -f "data/geojson/cities.geojson" ]; then
    echo "⚠️  GeoJSON data not found. Run examples first:"
    echo "   python examples/01_simple_geojson.py"
    echo ""
    exit 1
fi

echo "🚀 Starting Dagster UI..."
echo ""
echo "Features:"
echo "  - Visual lineage graph (dbt-style)"
echo "  - Asset catalog with metadata"
echo "  - Real-time pipeline monitoring"
echo "  - Data quality tracking"
echo ""
echo "================================================================================"
echo "Opening Dagster UI at: http://localhost:3000"
echo "================================================================================"
echo ""
echo "Press Ctrl+C to stop"
echo ""

# Start Dagster
dagster dev -f dagster_assets.py
