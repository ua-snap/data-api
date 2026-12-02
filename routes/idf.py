"""
NG-IDF (next-generation intensity-duration-frequency) curves for Alaska places.

The ngidf_places_fit coverage stores, for each place, forcing dataset, IDF
variable and duration, the 2-parameter Gumbel fit behind the curve: the
location xi, the scale alpha and the number of annual maxima fitted, n_fit.
Everything a chart needs follows from those three numbers:

    depth(T)    = xi - alpha * ln(-ln(p)),   p = 1 - 1/T
    ci_lower(T) = xi + alpha * k_lower[n_fit](p)
    ci_upper(T) = xi + alpha * k_upper[n_fit](p)

The k table (90% CI of the NG-IDF app's parametric bootstrap) is read from the
coverage's own metadata, so this module keeps no copy of it. Ensemble-mean rows
have no CI; their member range is the min and max of the member curves.

Curation and method: https://github.com/ua-snap/ng-idf_curation
"""

import ast
import asyncio
import json
import logging
import math
import re

from flask import render_template, request, jsonify

from . import routes
from fetch_data import fetch_data, describe_via_wcps
from generate_urls import generate_wcs_query_url
from csv_functions import create_csv

logger = logging.getLogger(__name__)

idf_coverage_id = "ngidf_places_fit"

# Return periods (years) served by the endpoint. Each one's non-exceedance
# probability (1 - 1/T) is a row of the coverage's CI k table, so every depth
# comes with its CI.
idf_return_periods = [2, 5, 10, 25, 50, 100, 500]

idf_variable_keys = {
    "P": "precipitation",
    "W_veg": "ng",
}

# Friendly keys, labels and fitted water years for the coverage's dataset axis.
# Any dataset the coverage gains later falls back to its lowercased name.
idf_dataset_info = {
    "Daymet_historical": ("daymet_historical", "Daymet, historical", "1991-2021"),
    "WRF_historical": ("wrf_historical", "WRF ERA5, historical", "1991-2021"),
    "WRF_medium": ("wrf_medium", "WRF PGW, medium warming", "2035-2065"),
    "WRF_high": ("wrf_high", "WRF PGW, high warming", "2035-2065"),
    "CESM_hist_LE2": ("cesm_historical_le2", "CESM2-LE 2, historical", "1991-2021"),
    "CESM_hist_LE4": ("cesm_historical_le4", "CESM2-LE 4, historical", "1991-2021"),
    "CESM_hist_LE7": ("cesm_historical_le7", "CESM2-LE 7, historical", "1991-2021"),
    "CESM_hist_LE9": ("cesm_historical_le9", "CESM2-LE 9, historical", "1991-2021"),
    "CESM_futu_LE2": ("cesm_future_le2", "CESM2-LE 2, future", "2035-2065"),
    "CESM_futu_LE4": ("cesm_future_le4", "CESM2-LE 4, future", "2035-2065"),
    "CESM_futu_LE7": ("cesm_future_le7", "CESM2-LE 7, future", "2035-2065"),
    "CESM_futu_LE9": ("cesm_future_le9", "CESM2-LE 9, future", "2035-2065"),
    "CESM_hist_LE2_nearterm": (
        "cesm_historical_le2_near_term",
        "CESM2-LE 2, historical near term",
        "2007-2021",
    ),
    "CESM_hist_LE4_nearterm": (
        "cesm_historical_le4_near_term",
        "CESM2-LE 4, historical near term",
        "2007-2021",
    ),
    "CESM_hist_LE7_nearterm": (
        "cesm_historical_le7_near_term",
        "CESM2-LE 7, historical near term",
        "2007-2021",
    ),
    "CESM_hist_LE9_nearterm": (
        "cesm_historical_le9_near_term",
        "CESM2-LE 9, historical near term",
        "2007-2021",
    ),
    "CESM_futu_LE2_nearterm": (
        "cesm_future_le2_near_term",
        "CESM2-LE 2, future near term",
        "2035-2049",
    ),
    "CESM_futu_LE4_nearterm": (
        "cesm_future_le4_near_term",
        "CESM2-LE 4, future near term",
        "2035-2049",
    ),
    "CESM_futu_LE7_nearterm": (
        "cesm_future_le7_near_term",
        "CESM2-LE 7, future near term",
        "2035-2049",
    ),
    "CESM_futu_LE9_nearterm": (
        "cesm_future_le9_near_term",
        "CESM2-LE 9, future near term",
        "2035-2049",
    ),
    "CESM_hist_ensemble_mean": (
        "cesm_historical_ensemble_mean",
        "CESM2-LE ensemble mean, historical",
        "1991-2021",
    ),
    "CESM_futu_ensemble_mean": (
        "cesm_future_ensemble_mean",
        "CESM2-LE ensemble mean, future",
        "2035-2065",
    ),
    "CESM_hist_ensemble_mean_nearterm": (
        "cesm_historical_ensemble_mean_near_term",
        "CESM2-LE ensemble mean, historical near term",
        "2007-2021",
    ),
    "CESM_futu_ensemble_mean_nearterm": (
        "cesm_future_ensemble_mean_near_term",
        "CESM2-LE ensemble mean, future near term",
        "2035-2049",
    ),
}

# Coverage metadata never changes between releases of the coverage, so it is
# fetched once per process, on the first request rather than at import, so the
# API still starts when Rasdaman is unreachable.
_idf_coverage_info = None


def parse_idf_coverage_info(coverage_metadata):
    """Pull the axis encodings, k table and dataset notes out of the
    coverage's describe() JSON.

    Args:
        coverage_metadata (dict): output of describe_via_wcps()
    Returns:
        dict with the encodings (index -> label) of each axis, the k table
        keyed by n_fit, and the coverage's descriptive attributes
    """
    meta = coverage_metadata["metadata"]
    axes = meta["axes"]
    encodings = {
        axis: ast.literal_eval(axes[axis]["encoding"])
        for axis in ["location", "dataset", "variable", "duration"]
    }
    k_table = json.loads(meta["ci_k_table"])
    probabilities = k_table["probabilities"]
    k = {
        int(n_fit): {
            "lower": dict(zip(probabilities, k_table["k_lower"][n_fit])),
            "upper": dict(zip(probabilities, k_table["k_upper"][n_fit])),
        }
        for n_fit in k_table["k_lower"]
    }
    return {
        "encodings": encodings,
        "location_index": {v: i for i, v in encodings["location"].items()},
        "k": k,
        "ci_level_percent": k_table["ci_level_percent"],
        "dataset_descriptions": json.loads(meta.get("dataset_descriptions", "{}")),
        "variable_descriptions": json.loads(meta.get("variable_descriptions", "{}")),
        "date_created": meta.get("date_created"),
        "processing_code": meta.get("processing_code"),
    }


def get_idf_coverage_info():
    """Return the parsed coverage metadata, fetching it on first use."""
    global _idf_coverage_info
    if _idf_coverage_info is None:
        coverage_metadata = asyncio.run(describe_via_wcps(idf_coverage_id))
        _idf_coverage_info = parse_idf_coverage_info(coverage_metadata)
    return _idf_coverage_info


async def fetch_idf_place(location_index):
    """Fetch every fit for one place.

    Args:
        location_index (int): index of the place on the coverage's location axis
    Returns:
        nested list [dataset][variable][duration] of "xi alpha n_fit" strings
    """
    request_str = (
        f"GetCoverage&COVERAGEID={idf_coverage_id}"
        f"&SUBSET=location({location_index})&FORMAT=application/json"
    )
    return await fetch_data([generate_wcs_query_url(request_str)])


def parse_fit(cell):
    """Parse one "xi alpha n_fit" cell, returning None for nodata."""
    values = []
    for v in cell.split():
        if v in ("null", "nan"):
            values.append(None)
        else:
            values.append(float(v))
    xi, alpha, n_fit = values
    if xi is None or alpha is None or xi == -9999 or alpha == -9999:
        return None
    if n_fit is not None and n_fit != -9999:
        n_fit = int(n_fit)
    else:
        n_fit = None
    return {"xi": xi, "alpha": alpha, "n_fit": n_fit}


def probability(return_period):
    """Non-exceedance probability of a return period, rounded to the k table's
    precision so it can be used as a key."""
    return round(1 - 1 / return_period, 3)


def gumbel_depth(xi, alpha, p):
    """Gumbel quantile (lmom quagum): depth at non-exceedance probability p."""
    return xi - alpha * math.log(-math.log(p))


def build_curve(fit, k):
    """Depth and CI at each return period from one fit.

    Args:
        fit (dict): {"xi", "alpha", "n_fit"}
        k (dict): the coverage's k table keyed by n_fit
    Returns:
        dict keyed by return period (str) of {"depth", "ci_lower", "ci_upper"}
    """
    k_row = k.get(fit["n_fit"])
    curve = {}
    for T in idf_return_periods:
        p = probability(T)
        point = {"depth": round(gumbel_depth(fit["xi"], fit["alpha"], p), 2)}
        if k_row is not None and p in k_row["lower"]:
            point["ci_lower"] = round(fit["xi"] + fit["alpha"] * k_row["lower"][p], 2)
            point["ci_upper"] = round(fit["xi"] + fit["alpha"] * k_row["upper"][p], 2)
        curve[str(T)] = point
    return curve


def ensemble_members(dataset_name, dataset_names):
    """Names of the member rows behind an ensemble-mean row, e.g.
    CESM_hist_ensemble_mean_nearterm -> CESM_hist_LE<n>_nearterm."""
    match = re.fullmatch(r"(.+_)ensemble_mean(.*)", dataset_name)
    if not match:
        return []
    prefix, suffix = match.groups()
    pattern = re.escape(prefix) + r"LE\d+" + re.escape(suffix)
    return [name for name in dataset_names if re.fullmatch(pattern, name)]


def package_idf_data(place_id, raw, info):
    """Turn the raw [dataset][variable][duration] fits into the JSON response.

    Args:
        place_id (str): SNAP place id, e.g. AK148
        raw (list): output of fetch_idf_place()
        info (dict): output of get_idf_coverage_info()
    Returns:
        dict, or None if the place has no curves at all
    """
    enc = info["encodings"]
    dataset_names = [enc["dataset"][i] for i in sorted(enc["dataset"])]

    # fits[variable][duration][dataset name] = fit dict or None
    fits = {}
    for di, dataset_name in enumerate(dataset_names):
        for vi in sorted(enc["variable"]):
            for ui in sorted(enc["duration"]):
                fit = parse_fit(raw[di][vi][ui])
                fits.setdefault(vi, {}).setdefault(ui, {})[dataset_name] = fit

    data = {}
    for vi, by_duration in fits.items():
        var_key = idf_variable_keys.get(enc["variable"][vi], enc["variable"][vi])
        for ui, by_dataset in by_duration.items():
            dur_key = f"{enc['duration'][ui]}h"
            for dataset_name, fit in by_dataset.items():
                if fit is None:
                    continue
                ds_key = idf_dataset_info.get(dataset_name, (dataset_name.lower(),))[0]
                entry = {
                    "xi": round(fit["xi"], 4),
                    "alpha": round(fit["alpha"], 4),
                }
                if fit["n_fit"] is not None:
                    entry["n_fit"] = fit["n_fit"]
                entry["return_periods"] = build_curve(fit, info["k"])

                # Ensemble means get the member range instead of a CI.
                members = [
                    by_dataset[m]
                    for m in ensemble_members(dataset_name, dataset_names)
                    if by_dataset.get(m) is not None
                ]
                if members:
                    for T in idf_return_periods:
                        p = probability(T)
                        depths = [gumbel_depth(m["xi"], m["alpha"], p) for m in members]
                        point = entry["return_periods"][str(T)]
                        point["member_min"] = round(min(depths), 2)
                        point["member_max"] = round(max(depths), 2)

                data.setdefault(var_key, {}).setdefault(dur_key, {})[ds_key] = entry

    if not data:
        return None

    datasets = {}
    for name in dataset_names:
        key, label, years = idf_dataset_info.get(name, (name.lower(), name, None))
        datasets[key] = {
            "label": label,
            "water_years_fitted": years,
            "description": info["dataset_descriptions"].get(name),
        }

    return {
        "place_id": place_id,
        "units": "mm",
        "return_periods": idf_return_periods,
        "durations_hours": [enc["duration"][i] for i in sorted(enc["duration"])],
        "ci_level_percent": info["ci_level_percent"],
        "variables": {
            idf_variable_keys.get(v, v): info["variable_descriptions"].get(v, v)
            for v in enc["variable"].values()
        },
        "datasets": datasets,
        "source": {
            "coverage": idf_coverage_id,
            "date_created": info["date_created"],
            "processing_code": info["processing_code"],
            "status": "provisional",
        },
        "data": data,
    }


@routes.route("/idf/")
def idf_about():
    return render_template("documentation/idf.html")


@routes.route("/idf/<place_id>")
def run_fetch_idf(place_id):
    """NG-IDF and precipitation IDF curves for one Alaska place.

    Args:
        place_id (str): SNAP place id, e.g. AK148

    Notes:
        example request: http://localhost:5000/idf/AK148
        CSV: http://localhost:5000/idf/AK148?format=csv
    """
    if not re.fullmatch(r"[A-Z]{2}\d{1,5}", place_id):
        return render_template("400/bad_request.html"), 400

    try:
        info = get_idf_coverage_info()
    except Exception as exc:
        logger.error(f"Error describing {idf_coverage_id}: {exc}")
        return render_template("502/upstream_unreachable.html"), 502

    location_index = info["location_index"].get(place_id)
    if location_index is None:
        return render_template("404/no_data.html"), 404

    try:
        raw = asyncio.run(fetch_idf_place(location_index))
    except Exception as exc:
        logger.error(f"Error fetching IDF data for {place_id}: {exc}")
        return render_template("502/upstream_unreachable.html"), 502

    try:
        result = package_idf_data(place_id, raw, info)
    except Exception as exc:
        logger.error(f"Error packaging IDF data for {place_id}: {exc}")
        return render_template("500/server_error.html"), 500

    if result is None:
        return render_template("404/no_data.html"), 404

    if request.args.get("format") == "csv":
        return create_csv(result, "idf", place_id=place_id)

    return jsonify(result)
