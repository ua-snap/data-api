import warnings

import geopandas as gpd
import numpy as np
import pytest
import rioxarray  # noqa: F401  registers the .rio accessor
import xarray as xr
from shapely.geometry import Polygon

from application import application
from zonal_stats import (
    compute_zonal_stats_weighted,
    get_scale_factor,
    native_pixel_weights,
    oversampled_polygon_mask,
    rasterize_polygon,
    zonal_means_weighted,
)

ALL_STATS = ("mean", "count", "min", "max", "unique_values_and_counts")
RES = 1000.0


def oversample(ds, scale_factor):
    """The Zonal Oversampling Process's nearest-neighbor resampling, built explicitly as the reference."""
    new_x = np.linspace(ds.X[0].item(), ds.X[-1].item(), ds.sizes["X"] * scale_factor)
    new_y = np.linspace(ds.Y[0].item(), ds.Y[-1].item(), ds.sizes["Y"] * scale_factor)
    da_i = ds["Gray"].interp(method="nearest", coords={"X": new_x, "Y": new_y})
    return da_i.rio.set_spatial_dims("X", "Y")


def make_dataset(nx, ny, extra_dims=None, dtype=np.float32, seed=0, values=None):
    """Synthetic projected dataset in EPSG:3338 with descending Y, like a raster."""
    extra_dims = extra_dims or {}
    rng = np.random.default_rng(seed)
    x = 100_500.0 + RES * np.arange(nx)
    y = 1_500_500.0 - RES * np.arange(ny)
    shape = [len(v) for v in extra_dims.values()] + [ny, nx]
    if values is None:
        if np.issubdtype(dtype, np.integer):
            data = rng.integers(0, 50, size=shape).astype(dtype)
        else:
            data = rng.normal(250.0, 40.0, size=shape).astype(dtype)
    else:
        data = np.asarray(values).reshape(shape)
    dims = list(extra_dims) + ["Y", "X"]
    coords = {**{k: list(v) for k, v in extra_dims.items()}, "X": x, "Y": y}
    ds = xr.Dataset({"Gray": (dims, data)}, coords=coords)
    ds.rio.set_spatial_dims("X", "Y", inplace=True)
    ds.rio.write_crs("EPSG:3338", inplace=True)
    return ds


def make_polygon(ds, shrink=0.15, crs="EPSG:3338"):
    """An irregular pentagon covering part of the dataset's extent."""
    x0, x1 = float(ds.X.min()), float(ds.X.max())
    y0, y1 = float(ds.Y.min()), float(ds.Y.max())
    w, h = x1 - x0, y1 - y0
    pts = [
        (x0 + shrink * w, y0 + 0.3 * h),
        (x0 + 0.55 * w, y0 + shrink * h),
        (x1 - shrink * w, y0 + 0.45 * h),
        (x0 + 0.7 * w, y1 - shrink * h),
        (x0 + 0.25 * w, y1 - 0.2 * h),
    ]
    return gpd.GeoDataFrame(geometry=[Polygon(pts)], crs=crs)


def scale_factor_for(ds, polygon):
    return get_scale_factor(RES * RES, polygon.area)


def combos_for(ds):
    dims = [d for d in ds["Gray"].dims if d not in ("X", "Y")]
    grids = np.meshgrid(*[ds[d].values for d in dims], indexing="ij")
    return [
        {d: g.ravel()[i].item() for d, g in zip(dims, grids)}
        for i in range(grids[0].size if grids else 1)
    ]


def reference(ds, polygon, combos):
    """A per-combination loop over the explicitly oversampled array, in float64."""
    s = scale_factor_for(ds, polygon)
    da_i = oversample(ds, s)
    mask = rasterize_polygon(da_i, "X", "Y", polygon) == 1
    out = []
    for combo in combos:
        raw = da_i.sel(combo).transpose("Y", "X").values[mask]
        vals = raw.astype(np.float64)
        stats = {"dtype": raw.dtype, "count": vals.size}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            ok = vals[~np.isnan(vals)]
            stats["mean"] = ok.mean() if ok.size else np.nan
            stats["min"] = ok.min() if ok.size else np.nan
            stats["max"] = ok.max() if ok.size else np.nan
        u, c = np.unique(raw, return_counts=True)
        stats["unique_values_and_counts"] = {float(k): int(v) for k, v in zip(u, c)}
        out.append(stats)
    return out


def assert_close_to_reference(value, ref_value, dtype):
    """Within 4 ulps of the post-interpolation dtype from the float64 reference."""
    if np.isnan(ref_value):
        assert np.isnan(value)
        return
    ulp = np.spacing(np.abs(np.asarray(ref_value, dtype=dtype)))
    assert abs(value - ref_value) <= 4 * float(ulp)


def assert_matches_reference(results, refs, combos, stats):
    assert [c for c, _ in results] == combos
    for (_, got), ref in zip(results, refs):
        assert list(got) == [k for k in ALL_STATS if k in stats]
        if "mean" in stats:
            assert_close_to_reference(got["mean"], ref["mean"], ref["dtype"])
        if "count" in stats:
            assert got["count"] == ref["count"]
        for k in ("min", "max"):
            if k in stats:
                if np.isnan(ref[k]):
                    assert np.isnan(got[k])
                else:
                    assert got[k] == ref[k]
        if "unique_values_and_counts" in stats:
            assert [repr(k) for k in got["unique_values_and_counts"]] == [
                repr(k) for k in ref["unique_values_and_counts"]
            ]
            assert list(got["unique_values_and_counts"].values()) == list(
                ref["unique_values_and_counts"].values()
            )


###########################################
# 1. Native-pixel weights match the      #
#    oversampled mask, pixel for pixel    #
###########################################


def oversampled_weights(ds, scale_factor, polygon):
    """Count the masked oversampled pixels per native pixel, by oversampling an array of pixel ids."""
    ny, nx = ds.sizes["Y"], ds.sizes["X"]
    ids = ds[["Gray"]].isel({d: 0 for d in ds["Gray"].dims if d not in ("X", "Y")})
    ids = ids.assign(
        Gray=(("Y", "X"), np.arange(ny * nx, dtype=np.float64).reshape(ny, nx))
    )
    id_i = oversample(ids, scale_factor)
    mask = rasterize_polygon(id_i, "X", "Y", polygon)
    picked = id_i.transpose("Y", "X").values[mask == 1].astype(np.int64)
    return mask, np.bincount(picked, minlength=ny * nx).reshape(ny, nx)


@pytest.mark.parametrize(
    "nx, ny, scale_factor",
    [(5, 5, 3), (5, 5, 4), (5, 4, 5), (3, 3, 3), (7, 11, 2), (22, 53, 16), (14, 11, 9)],
)
def test_native_pixel_weights_equal_oversampled_counts(nx, ny, scale_factor):
    ds = make_dataset(nx, ny)
    polygon = make_polygon(ds)
    oversampled_mask, expected = oversampled_weights(ds, scale_factor, polygon)

    mask = oversampled_polygon_mask(ds, "X", "Y", scale_factor, polygon)

    np.testing.assert_array_equal(mask, oversampled_mask)
    np.testing.assert_array_equal(
        native_pixel_weights(ds, "X", "Y", scale_factor, mask), expected
    )


def test_native_pixel_weights_are_not_uniform_blocks():
    ds = make_dataset(5, 5)
    full = gpd.GeoDataFrame(
        geometry=[Polygon([(0, 0), (0, 3e6), (1e6, 3e6), (1e6, 0)])], crs="EPSG:3338"
    )
    mask = oversampled_polygon_mask(ds, "X", "Y", 4, full)

    weights = native_pixel_weights(ds, "X", "Y", 4, mask)

    np.testing.assert_array_equal(weights[0], [9, 15, 12, 15, 9])
    assert weights.sum() == 400


@pytest.mark.parametrize("nx, scale_factor", [(3, 3), (5, 5)])
def test_native_pixel_weights_on_midpoint_ties_and_edges_through_fine_centers(
    nx, scale_factor
):
    """Fine coordinates that land exactly on native midpoints, and polygon edges through fine pixel centers."""
    ds = make_dataset(nx, nx)
    fine_x = np.linspace(ds.X.values[0], ds.X.values[-1], nx * scale_factor)
    fine_y = np.linspace(ds.Y.values[0], ds.Y.values[-1], nx * scale_factor)
    polygon = gpd.GeoDataFrame(
        geometry=[
            Polygon(
                [
                    (fine_x[1], fine_y[1]),
                    (fine_x[-2], fine_y[2]),
                    (fine_x[-3], fine_y[-2]),
                    (fine_x[2], fine_y[-3]),
                ]
            )
        ],
        crs="EPSG:3338",
    )
    oversampled_mask, expected = oversampled_weights(ds, scale_factor, polygon)

    mask = oversampled_polygon_mask(ds, "X", "Y", scale_factor, polygon)

    np.testing.assert_array_equal(mask, oversampled_mask)
    np.testing.assert_array_equal(
        native_pixel_weights(ds, "X", "Y", scale_factor, mask), expected
    )


###############################################
# 2. Weighted stats match a float64 loop      #
###############################################


def test_four_dimensional_means_match_reference():
    ds = make_dataset(12, 9, {"era": [0, 1, 2], "model": [10, 11]}, seed=1)
    polygon = make_polygon(ds)
    combos = combos_for(ds)

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=("mean",)
    )

    assert_matches_reference(results, reference(ds, polygon, combos), combos, ("mean",))


def test_two_dimensional_input_returns_one_result():
    ds = make_dataset(10, 8, seed=2)
    polygon = make_polygon(ds)
    stats = ("mean", "min", "max")

    results = compute_zonal_stats_weighted(polygon, ds, "EPSG:3338", [{}], stats=stats)

    assert len(results) == 1
    assert_matches_reference(results, reference(ds, polygon, [{}]), [{}], stats)


def test_full_stats_match_reference():
    ds = make_dataset(9, 7, {"era": [0, 1]}, seed=3)
    polygon = make_polygon(ds)
    combos = combos_for(ds)

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=ALL_STATS
    )

    assert_matches_reference(results, reference(ds, polygon, combos), combos, ALL_STATS)


def test_categorical_counts_have_sorted_keys_and_one_nan_key():
    rng = np.random.default_rng(4)
    values = rng.choice([1.0, 2.0, 3.0, np.nan], size=(2, 2, 8, 9)).astype(np.float32)
    ds = make_dataset(9, 8, {"era": [0, 1], "snowpack": [0, 1]}, values=values)
    polygon = make_polygon(ds)
    combos = combos_for(ds)

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=("unique_values_and_counts",)
    )

    assert_matches_reference(
        results, reference(ds, polygon, combos), combos, ("unique_values_and_counts",)
    )
    for _, got in results:
        keys = list(got["unique_values_and_counts"])
        assert sum(np.isnan(k) for k in keys) <= 1


def test_only_requested_stats_are_returned():
    ds = make_dataset(9, 7, {"era": [0, 1]}, seed=5)
    polygon = make_polygon(ds)

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos_for(ds), stats=("mean",)
    )

    assert all(list(got) == ["mean"] for _, got in results)


def test_integer_data_matches_reference():
    ds = make_dataset(9, 7, {"era": [0, 1]}, dtype=np.int16, seed=6)
    polygon = make_polygon(ds)
    combos = combos_for(ds)
    stats = ("mean", "count", "min", "max")

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=stats
    )

    assert_matches_reference(results, reference(ds, polygon, combos), combos, stats)


def test_empty_mask_returns_nan_without_raising():
    ds = make_dataset(6, 6, {"era": [0, 1]})
    x, y = float(ds.X[2]), float(ds.Y[2])
    sliver = gpd.GeoDataFrame(
        geometry=[Polygon([(x, y), (x + 1, y), (x + 1, y + 1)])], crs="EPSG:3338"
    )

    results = compute_zonal_stats_weighted(
        sliver, ds, "EPSG:3338", combos_for(ds), stats=ALL_STATS
    )

    for _, got in results:
        assert np.isnan(got["mean"]) and np.isnan(got["min"]) and np.isnan(got["max"])
        assert got["count"] == 0
        assert got["unique_values_and_counts"] == {}


def test_all_nan_combination_is_nan_while_others_keep_values():
    values = make_dataset(8, 7, {"era": [0, 1]}, seed=7)["Gray"].values.copy()
    values[1] = np.nan
    ds = make_dataset(8, 7, {"era": [0, 1]}, values=values)
    polygon = make_polygon(ds)
    combos = combos_for(ds)

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=ALL_STATS
    )

    assert_matches_reference(results, reference(ds, polygon, combos), combos, ALL_STATS)
    assert not np.isnan(results[0][1]["mean"])
    assert np.isnan(results[1][1]["mean"])
    assert np.isnan(results[1][1]["min"]) and np.isnan(results[1][1]["max"])


def test_results_follow_the_order_of_the_combinations_passed_in():
    ds = make_dataset(8, 7, {"era": [0, 1, 2], "model": [5, 6]}, seed=8)
    polygon = make_polygon(ds)
    combos = combos_for(ds)[::-1]
    combos = combos[3:] + combos[:3]

    results = compute_zonal_stats_weighted(
        polygon, ds, "EPSG:3338", combos, stats=("mean",)
    )

    assert_matches_reference(results, reference(ds, polygon, combos), combos, ("mean",))


@pytest.mark.parametrize(
    "polygon_crs, dataset_crs", [("EPSG:4326", "EPSG:3338"), ("EPSG:4326", "EPSG:4326")]
)
def test_crs_problems_return_the_server_error_tuple(polygon_crs, dataset_crs):
    ds = make_dataset(6, 6)
    polygon = make_polygon(ds, crs=polygon_crs)

    with application.test_request_context():
        result = compute_zonal_stats_weighted(
            polygon, ds, dataset_crs, [{}], stats=("mean",)
        )

    assert isinstance(result, tuple)
    assert result[1] == 500


@pytest.mark.parametrize("nx, ny", [(6, 1), (1, 6)])
def test_single_row_or_column_grid_raises(nx, ny):
    """No resolution can be derived from a one-pixel-wide grid, as before."""
    ds = make_dataset(nx, ny)
    polygon = make_polygon(ds)

    with pytest.raises(rioxarray.exceptions.OneDimensionalRaster):
        compute_zonal_stats_weighted(polygon, ds, "EPSG:3338", [{}], stats=("mean",))


#########################################
# 3. Weighted time-series means         #
#########################################


def test_weighted_time_series_means_match_reference():
    ds = make_dataset(7, 9, {"time": np.arange(6)}, seed=9)
    ds["Gray"][2] = np.nan
    polygon = make_polygon(ds)
    s = scale_factor_for(ds, polygon)
    mask = oversampled_polygon_mask(ds, "X", "Y", s, polygon)
    refs = reference(ds, polygon, combos_for(ds))

    means = zonal_means_weighted(ds, "Gray", "X", "Y", s, mask)

    assert len(means) == 6
    for got, ref in zip(means, refs):
        assert_close_to_reference(got, ref["mean"], ref["dtype"])
