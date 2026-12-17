"""AZCOT (Arctic and Subarctic Zonal Characterization and Operational
Thresholding) cold-season climate statistics endpoint.

Reads the azcot_xy_wcs coverage (ERA5 0.25 degree grid, 60-90 N, all
longitudes; axes stat, period, lat, lon) at a point and returns every stat for
the Oct-Mar season and each month, with a fixed response structure: all stats
and all period keys are always present, with null where there is no data.
"""

import asyncio
import json
import logging
import math

from flask import render_template, request

from csv_functions import azcot_csv
from fetch_data import (
    all_communities_full,
    describe_via_wcps,
    fetch_data,
    get_encoding_from_axis_attributes,
)
from generate_requests import generate_wcs_getcov_str
from generate_urls import generate_wcs_query_url
from luts import AZCOT_CITATION, DATA_ERRORS, FETCH_ERRORS, azcot_stat_labels
from validate_data import place_name_and_type
from validate_request import (
    construct_latlon_bbox_from_coverage_bounds,
    latlon_is_numeric_and_in_geodetic_range,
    validate_latlon_in_bboxes,
)

from . import routes

logger = logging.getLogger(__name__)

azcot_coverage_id = "azcot_xy_wcs"

# The coverage's easternmost cell is centred on 179.75 and ends at 179.875.
# Longitudes east of that fall in the cell centred on -180, which Rasdaman only
# answers to as a negative longitude, so they are wrapped before querying.
AZCOT_LON_WRAP = 179.875

AZCOT_ALLOWED_PARAMS = {"format", "community"}
AZCOT_DECIMALS = 2


def get_azcot_metadata():
    """Read the coverage metadata once and decode what packaging needs.

    The stat and period encodings come from the axis attributes. The global
    attributes (units, code tables, ...) are JSON strings. Don't use
    validate_request.get_axis_encodings() here: the lat and lon axes have no
    encoding attribute, so it would raise.

    Returns:
        dict of the decoded coverage metadata
    """
    metadata = asyncio.run(describe_via_wcps(azcot_coverage_id))
    attrs = metadata["metadata"]
    code_tables = json.loads(attrs["code_tables"])
    return {
        "stats": get_encoding_from_axis_attributes("stat", metadata),
        "periods": get_encoding_from_axis_attributes("period", metadata),
        "units": json.loads(attrs["stat_units"]),
        "codes": {
            name: {int(code): label for code, label in table.items()}
            for name, table in code_tables.items()
        },
        "season_only": set(json.loads(attrs["season_only_stats"])),
        "nodata": float(attrs.get("nodata", -9999)),
        "bbox": construct_latlon_bbox_from_coverage_bounds(metadata),
    }


azcot_metadata = get_azcot_metadata()

_missing_labels = [
    stat
    for stat in azcot_metadata["stats"].values()
    if stat not in azcot_stat_labels
]
if _missing_labels:
    logger.warning(
        "AZCOT stats with no short label in luts.azcot_stat_labels "
        f"(falling back to the stat ID): {_missing_labels}"
    )


def azcot_value(raw, code_table, nodata):
    """Decode one raw coverage value.

    Args:
        raw: value from the coverage (number, or None for nodata)
        code_table (dict or None): code -> label table for coded stats
        nodata (float): the coverage's nodata value

    Returns:
        None for nodata, the label for a coded stat, otherwise the number
        rounded to AZCOT_DECIMALS places
    """
    if raw is None:
        return None
    value = float(raw)
    if math.isnan(value) or value == nodata:
        return None
    if code_table is not None:
        return code_table[int(round(value))]
    return round(value, AZCOT_DECIMALS)


def package_azcot_data(point_data, metadata, community, lat, lon):
    """Package a point's [stat][period] nested list into the AZCOT response.

    Every stat in the coverage is present, in coverage order. Season-only stats
    carry only the "season" period; every other stat carries all periods.
    Coded stats are decoded to their labels and have units of None.

    Args:
        point_data (list): nested list [stat][period] from the WCS query
        metadata (dict): output of get_azcot_metadata()
        community (dict or None): {"id", "name"} of the requested community
        lat (float): requested latitude
        lon (float): requested longitude

    Returns:
        dict with "metadata" and "data" keys
    """
    data = {}
    for stat_index, stat in sorted(metadata["stats"].items()):
        units = metadata["units"][stat]
        code_table = None
        if units.startswith("code:"):
            code_table = metadata["codes"][units.split(":", 1)[1]]

        values = {}
        for period_index, period in sorted(metadata["periods"].items()):
            if stat in metadata["season_only"] and period != "season":
                continue
            values[period] = azcot_value(
                point_data[stat_index][period_index], code_table, metadata["nodata"]
            )

        data[stat] = {
            "description": azcot_stat_labels.get(stat, stat),
            "units": None if code_table is not None else units,
            "values": values,
        }

    return {
        "metadata": {
            "community": community,
            "lat": lat,
            "lon": lon,
            "citation": AZCOT_CITATION,
        },
        "data": data,
    }


def all_azcot_values_null(results):
    """Return whether every value in a packaged AZCOT response is None."""
    return all(
        value is None
        for stat in results["data"].values()
        for value in stat["values"].values()
    )


async def fetch_azcot_point_data(lat, lon):
    """Fetch all stats and periods at a point with one WCS GetCoverage request.

    Args:
        lat (float): latitude
        lon (float): longitude, already wrapped into the coverage's range

    Returns:
        nested list [stat][period]
    """
    # In EPSG:4326, generate_wcs_getcov_str takes x = lon and y = lat.
    wcs_str = generate_wcs_getcov_str(
        lon, lat, cov_id=azcot_coverage_id, projection="EPSG:4326"
    )
    return await fetch_data([generate_wcs_query_url(wcs_str)])


@routes.route("/azcot/")
@routes.route("/azcot/point/")
def azcot_about():
    """Render AZCOT endpoint documentation."""
    return render_template(
        "documentation/azcot.html",
        stat_labels=azcot_stat_labels,
        metadata=azcot_metadata,
    )


@routes.route("/azcot/point/<lat>/<lon>")
def run_azcot_point(lat, lon):
    """AZCOT cold-season climate statistics at a point.

    Optional GET parameters:
        community: community ID (e.g. AK124) used to label the response
        format=csv: return a CSV download instead of JSON

    Returns:
        JSON-like dict of all AZCOT stats at the point, or a CSV response
    """
    if not set(request.args).issubset(AZCOT_ALLOWED_PARAMS):
        return render_template("422/invalid_get_parameter.html"), 422

    if latlon_is_numeric_and_in_geodetic_range(lat, lon) != True:
        return render_template("400/bad_request.html"), 400

    lat_float = float(lat)
    lon_float = float(lon)
    query_lon = lon_float - 360 if lon_float > AZCOT_LON_WRAP else lon_float

    bbox = azcot_metadata["bbox"]
    if validate_latlon_in_bboxes(lat_float, query_lon, [bbox]) == 422:
        return (
            render_template("422/invalid_latlon_outside_coverage.html", bboxes=[bbox]),
            422,
        )

    community = None
    community_id = request.args.get("community")
    if community_id:
        if community_id not in all_communities_full:
            return render_template("400/bad_request.html"), 400
        community_name, _ = place_name_and_type(community_id)
        community = {"id": community_id, "name": community_name}

    try:
        point_data = asyncio.run(fetch_azcot_point_data(lat_float, query_lon))
    except FETCH_ERRORS:
        logger.exception("Unable to retrieve AZCOT data from Rasdaman")
        return render_template("502/upstream_unreachable.html"), 502

    try:
        results = package_azcot_data(
            point_data, azcot_metadata, community, lat_float, lon_float
        )
    except DATA_ERRORS:
        logger.exception("Unable to package AZCOT data")
        return render_template("500/server_error.html"), 500

    if all_azcot_values_null(results):
        return render_template("404/no_data.html"), 404

    if request.args.get("format") == "csv":
        return azcot_csv(results, lat, lon)

    return results
