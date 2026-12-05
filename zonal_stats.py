"""Zonal statistics for a polygon, as the Zonal Oversampling Process (ZOP) defines them.
Read more about ZOP here: https://github.com/ua-snap/zonal_stats

ZOP resamples the data grid to a finer grid by nearest neighbor, rasterizes the polygon onto the
finer grid, and takes stats over the finer pixels inside the polygon. Every finer pixel is a copy
of one native pixel, so the same stats come from the native pixels themselves, each counted as
many times as it is copied inside the polygon. That count is the pixel's weight. This module
computes the weights and the weighted stats, and never builds the finer data grid.

How data flows through the module
---------------------------------
1. Scale factor   get_scale_factor: how many times finer the oversampled grid is, per axis.
2. Polygon mask   oversampled_polygon_mask: the polygon rasterized onto the finer grid,
                  a 2D (y, x) array of 1 inside and 0 outside.
3. Weights        native_pixel_weights: for each native pixel, the number of in-polygon finer
                  pixels that copy it, a 2D (y, x) array at native resolution. Pixels outside
                  the polygon get weight 0.
4. Pixel values   _in_polygon_values: the values of the native pixels with a nonzero weight, as a
                  2D (rows, pixels) array with one row per combination of the non-spatial
                  dimensions (such as model, scenario and era).
5. Stats          _weighted_stats: the weighted mean, count, min, max or value counts of each row.

Entry points
------------
compute_zonal_stats_weighted runs steps 1 to 5, from a polygon and a dataset, and returns the
stats of each requested combination of dimension values. Most area routes use it.

zonal_means_weighted runs steps 3 to 5, for means only. The era5wrf and fire_weather routes use
it: they do steps 1 and 2 themselves, once, and reuse the polygon mask for every variable.
"""

import logging
import warnings
import numpy as np
import xarray as xr
from rasterio.features import rasterize
from rasterio.crs import CRS
from flask import render_template

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def compute_zonal_stats_weighted(
    polygon,
    dataset,
    crs,
    dimension_combinations,
    var_name="Gray",
    x_dim="X",
    y_dim="Y",
    stats=("mean",),
):
    """Compute zonal stats of a dataset over a polygon, for each requested combination of dimension values.

    Args:
        polygon (geopandas.GeoDataFrame): polygon to compute zonal statistics for. Must be in the same CRS as the dataset.
        dataset (xarray.Dataset): xarray dataset returned from fetching a bbox from a coverage
        crs (str): coordinate reference system of the dataset. Must be in the same CRS as the polygon.
        dimension_combinations (list): list of dicts, each mapping every non-spatial dimension name to a coordinate value
        var_name (str): name of the variable. Default is "Gray", the default name used when ingesting into Rasdaman.
        x_dim (str): name of the x dimension. Default is "X".
        y_dim (str): name of the y dimension. Default is "Y".
        stats (iterable): stats to compute: any of "mean", "count", "min", "max", "unique_values_and_counts"
    Returns:
        list: (dimension combination, stats dict) tuples, in the order of dimension_combinations.
            When the CRS checks fail, a (rendered error page, 500) tuple instead.
    """
    # Step 1: how much finer the oversampled grid is
    error, scale_factor = _check_crs_and_get_scale_factor(
        polygon, dataset, crs, x_dim, y_dim
    )
    if error:
        return error

    # Steps 2 and 3: weight each native pixel by the in-polygon finer pixels that copy it
    polygon_mask = oversampled_polygon_mask(
        dataset, x_dim, y_dim, scale_factor, polygon
    )
    weights = native_pixel_weights(dataset, x_dim, y_dim, scale_factor, polygon_mask)

    # Step 4: the in-polygon pixel values, one row per combination of the non-spatial dims
    da = dataset[var_name]
    inside = weights > 0
    values, row_dims = _in_polygon_values(da, inside, x_dim, y_dim)

    # Step 5: the stats of the requested combinations, in the order requested
    rows = _row_numbers(da, row_dims, dimension_combinations)
    stats_per_row = _weighted_stats(values[rows], weights[inside], stats)
    return list(zip(dimension_combinations, stats_per_row))


def zonal_means_weighted(ds, var_name, x_dim, y_dim, scale_factor, polygon_array):
    """Compute zonal means of a dataset over a polygon mask built by oversampled_polygon_mask.

    Args:
        ds (xarray.Dataset): dataset at native resolution
        var_name (str): name of the variable
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): scale factor the mask was built with
        polygon_array (numpy.ndarray): 2D (y, x) polygon mask on the oversampled grid
    Returns:
        list: means nested in the order of the non-spatial dims (a flat list for a time series)
    """
    # Step 3: weight each native pixel by the in-polygon finer pixels that copy it
    weights = native_pixel_weights(ds, x_dim, y_dim, scale_factor, polygon_array)

    # Step 4: the in-polygon pixel values, one row per combination of the non-spatial dims
    da = ds[var_name]
    inside = weights > 0
    values, row_dims = _in_polygon_values(da, inside, x_dim, y_dim)

    # Step 5: the mean of every row, reshaped back into the non-spatial dims
    means = _weighted_means(values, weights[inside])
    return means.reshape([da.sizes[dim] for dim in row_dims]).tolist()


# ---------------------------------------------------------------------------
# Step 1: scale factor
# ---------------------------------------------------------------------------


def _check_crs_and_get_scale_factor(polygon, dataset, crs, x_dim, y_dim):
    """Check that the polygon and dataset share a projected CRS, then get the scale factor.

    Also records the spatial dims and CRS on the dataset, in place, for rioxarray.

    Returns:
        tuple: (error, scale factor). The error is a (rendered error page, 500) tuple when a
            check fails, with no scale factor; otherwise it is None.
    """
    if str(polygon.crs) != crs:
        logger.debug("Polygon and dataset CRS do not match")
        return (render_template("500/server_error.html"), 500), None

    if not CRS.from_string(crs).is_projected:
        logger.debug("Dataset CRS is not projected")
        return (render_template("500/server_error.html"), 500), None

    dataset.rio.set_spatial_dims(x_dim, y_dim)
    dataset.rio.write_crs(crs, inplace=True)

    # assumes square pixels and a projection in meters
    x_resolution, y_resolution = dataset.rio.resolution()
    grid_cell_area_m2 = abs(x_resolution) * abs(y_resolution)
    return None, get_scale_factor(grid_cell_area_m2, polygon.area)


def get_scale_factor(grid_cell_area, polygon_area):
    """Get how many times finer than the data grid the oversampled grid is, per axis.

    The smaller the polygon is compared with a grid cell, the finer the grid, so that even a
    polygon smaller than one grid cell covers many finer pixels. The factor is 16 for a polygon
    much smaller than a grid cell and falls toward 2 as the polygon grows.

    Args:
        grid_cell_area (float): area of one grid cell
        polygon_area (array-like): area of the polygon as a single value, such as GeoDataFrame.area.
            Must be in the same units as grid_cell_area.
    Returns:
        int: scale factor from 2 to 16, or a (rendered error page, 500) tuple when grid_cell_area is not positive
    """
    if grid_cell_area <= 0:
        return render_template("500/server_error.html"), 500

    # a hyperbola in the ratio of polygon area to grid cell area, rounded up
    area_ratio = polygon_area / grid_cell_area
    scale_factor = np.ceil(350 / (area_ratio + 24) + 1)[0]
    return int(scale_factor)


# ---------------------------------------------------------------------------
# Step 2: polygon mask on the oversampled grid
# ---------------------------------------------------------------------------


def oversampled_polygon_mask(ds, x_dim, y_dim, scale_factor, polygon):
    """Rasterize a polygon onto the oversampled grid, without oversampling any data.

    Args:
        ds (xarray.Dataset or xarray.DataArray): data at native resolution
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): scale factor of the oversampled grid
        polygon (geopandas.GeoDataFrame): polygon in the same CRS as the data
    Returns:
        numpy.ndarray: 2D (y, x) array on the oversampled grid, 1 inside the polygon and 0 outside
    """
    new_x, new_y = _oversampled_coords(ds, x_dim, y_dim, scale_factor)
    # An all-zero grid with the oversampled coordinates, for rioxarray to compute the grid's
    # transform from. broadcast_to makes it take no memory.
    grid = xr.DataArray(
        np.broadcast_to(np.uint8(0), (new_y.size, new_x.size)),
        dims=(y_dim, x_dim),
        coords={y_dim: new_y, x_dim: new_x},
    )
    grid = grid.rio.set_spatial_dims(x_dim, y_dim)
    return rasterize_polygon(grid, x_dim, y_dim, polygon)


def _oversampled_coords(ds, x_dim, y_dim, scale_factor):
    """Coordinates of the oversampled grid along x and y.

    Each axis gets scale_factor times as many coordinates as the native grid, evenly spaced from
    the first native coordinate to the last.
    """
    new_x = np.linspace(
        ds[x_dim][0].item(), ds[x_dim][-1].item(), ds.sizes[x_dim] * scale_factor
    )
    new_y = np.linspace(
        ds[y_dim][0].item(), ds[y_dim][-1].item(), ds.sizes[y_dim] * scale_factor
    )
    return new_x, new_y


def rasterize_polygon(grid, x_dim, y_dim, polygon):
    """Rasterize a polygon onto a grid: 1 for pixels whose center is inside the polygon, 0 elsewhere.

    Args:
        grid (xarray.DataArray): data array on the grid to rasterize onto
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        polygon (geopandas.GeoDataFrame): polygon to rasterize. Must be in the same CRS as the grid.
    Returns:
        numpy.ndarray: 2D (y, x) array with the rasterized polygon
    """
    return rasterize(
        [(polygon.geometry.iloc[0], 1)],
        # numpy arrays are in (y, x) order
        out_shape=(grid[y_dim].size, grid[x_dim].size),
        # recalc computes the transform from the coordinates; without it, rioxarray can use a
        # stored native-resolution transform and the polygon is not aligned with the grid
        transform=grid.rio.transform(recalc=True),
        fill=0,
        all_touched=False,
    )


# ---------------------------------------------------------------------------
# Step 3: weight of each native pixel
# ---------------------------------------------------------------------------


def native_pixel_weights(ds, x_dim, y_dim, scale_factor, polygon_array):
    """Count, for each native pixel, the in-polygon oversampled pixels that copy it.

    Args:
        ds (xarray.Dataset or xarray.DataArray): data at native resolution
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): scale factor the polygon mask was built with
        polygon_array (numpy.ndarray): 2D (y, x) polygon mask on the oversampled grid
    Returns:
        numpy.ndarray: 2D (y, x) integer weights at native resolution, 0 outside the polygon
    """
    # the native column and row that each oversampled column and row copies
    new_x, new_y = _oversampled_coords(ds, x_dim, y_dim, scale_factor)
    source_col = _source_indices(ds, x_dim, new_x)
    source_row = _source_indices(ds, y_dim, new_y)

    # Number the native pixels row by row (row * nx + col), then look up the number of the
    # native pixel behind every oversampled pixel. The result has the oversampled grid's shape.
    ny, nx = ds.sizes[y_dim], ds.sizes[x_dim]
    source_pixel = source_row[:, None] * nx + source_col[None, :]

    # count the in-polygon oversampled pixels behind each native pixel
    counts = np.bincount(source_pixel[polygon_array == 1], minlength=ny * nx)
    return counts.reshape(ny, nx)


def _source_indices(ds, dim, new_coords):
    """Get the native index that nearest-neighbor interpolation copies to each new coordinate along dim.

    Interpolates the native indices (0, 1, 2, ...) with the same xarray call that oversampling
    uses on the data, so a new coordinate exactly halfway between two native ones picks the same
    native pixel as oversampling does. Rounding the coordinates by hand can pick the other one.
    """
    native_indices = xr.DataArray(
        np.arange(ds.sizes[dim], dtype=np.float64), dims=dim, coords={dim: ds[dim]}
    )
    copied = native_indices.interp(method="nearest", coords={dim: new_coords})
    return copied.values.astype(np.int64)


# ---------------------------------------------------------------------------
# Step 4: in-polygon pixel values, one row per combination of the non-spatial dims
# ---------------------------------------------------------------------------


def _in_polygon_values(da, inside, x_dim, y_dim):
    """Get the values of the native pixels inside the polygon, as a 2D (rows, pixels) array.

    The non-spatial dims are flattened into rows in C order: for dims (model, scenario), row 0
    is the first model and first scenario, row 1 the first model and second scenario, and so on.
    Pixels are in (y, x) row-major order, the same order as weights[inside].

    Args:
        da (xarray.DataArray): data at native resolution
        inside (numpy.ndarray): 2D (y, x) boolean array, True for pixels with a nonzero weight
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
    Returns:
        tuple: (values, row_dims). values is the (rows, pixels) array, with a single row when
            there are no non-spatial dims. row_dims lists the non-spatial dims in the order
            they were flattened.
    """
    row_dims = [dim for dim in da.dims if dim not in (x_dim, y_dim)]
    grid = da.transpose(*row_dims, y_dim, x_dim).values
    # nearest-neighbor interpolation turns integer data into float64, so do the same here
    if not np.issubdtype(grid.dtype, np.floating):
        grid = grid.astype(np.float64)

    # Indexing with the 2D mask collapses the y and x axes into one pixel axis. The sizes are
    # given explicitly because reshape(-1, 0) fails when the polygon covers no pixel.
    n_rows = int(np.prod(grid.shape[:-2]))
    n_pixels = int(inside.sum())
    return grid[..., inside].reshape(n_rows, n_pixels), row_dims


def _row_numbers(da, row_dims, dimension_combinations):
    """Get the row of _in_polygon_values that holds each combination of dimension values."""
    if not row_dims:
        # no non-spatial dims, so there is a single row
        return np.zeros(len(dimension_combinations), dtype=np.int64)

    # the position of each combination's values along each dim, one row per combination
    positions = np.array(
        [
            [da.indexes[dim].get_loc(combo[dim]) for dim in row_dims]
            for combo in dimension_combinations
        ],
        dtype=np.int64,
    ).reshape(-1, len(row_dims))
    # the same C-order flattening as _in_polygon_values
    return np.ravel_multi_index(positions.T, [da.sizes[dim] for dim in row_dims])


# ---------------------------------------------------------------------------
# Step 5: weighted stats of each row
# ---------------------------------------------------------------------------
# Each stat function takes the (rows, pixels) values and the (pixels,) weights, and returns
# one result per row.


def _weighted_means(values, weights):
    """Get the weighted mean of each row, skipping NaN, accumulated in float64.

    Returns:
        numpy.ndarray: (rows,) float64 means, NaN for a row with no valid value
    """
    valid = ~np.isnan(values)
    weights = weights.astype(np.float64)
    # np.sum adds in pairs, which keeps the float64 rounding error small. A matrix product
    # adds in sequence and drifts a few units in the last place from oversampled results.
    weighted_sums = np.sum(np.where(valid, values, 0) * weights, axis=-1)
    # sums of integer weights, so a matrix product is exact here
    valid_weights = valid @ weights
    # a row with no valid value divides 0 by 0, giving NaN
    with np.errstate(invalid="ignore", divide="ignore"):
        return weighted_sums / valid_weights


def _weighted_counts(values, weights):
    """Get the number of in-polygon oversampled pixels, NaN pixels included, for each row.

    The count is the same for every row.
    """
    return [int(weights.sum())] * values.shape[0]


def _mins(values, weights):
    """Get the smallest value of each row, skipping NaN. Weights do not change it."""
    return _reduce_skipping_nan(np.nanmin, values)


def _maxes(values, weights):
    """Get the largest value of each row, skipping NaN. Weights do not change it."""
    return _reduce_skipping_nan(np.nanmax, values)


def _reduce_skipping_nan(reduce, values):
    """Apply np.nanmin or np.nanmax to each row, giving NaN for an empty or all-NaN row."""
    if values.shape[1] == 0:
        # np.nanmin and np.nanmax raise on rows with no pixels
        return [np.nan] * values.shape[0]
    with warnings.catch_warnings():
        # they warn on all-NaN rows, which give NaN
        warnings.simplefilter("ignore", RuntimeWarning)
        return reduce(values, axis=-1).tolist()


def _weighted_value_counts(values, weights):
    """Count the in-polygon oversampled pixels of each distinct value, for each row.

    Returns:
        list: one {value: count} dict per row, sorted by value, with every NaN pixel counted
            under a single NaN key; {} for a row with no pixels
    """
    counts_per_row = []
    for row in values:
        distinct_values, value_of_pixel = np.unique(row, return_inverse=True)
        counts = np.bincount(
            value_of_pixel, weights=weights, minlength=distinct_values.size
        )
        counts_per_row.append(
            {float(value): int(count) for value, count in zip(distinct_values, counts)}
        )
    return counts_per_row


# The stats compute_zonal_stats_weighted can return, in the key order of its stats dicts.
_STAT_FUNCTIONS = {
    "mean": lambda values, weights: _weighted_means(values, weights).tolist(),
    "count": _weighted_counts,
    "min": _mins,
    "max": _maxes,
    "unique_values_and_counts": _weighted_value_counts,
}


def _weighted_stats(values, weights, stats):
    """Compute the requested stats of each row of in-polygon pixel values.

    Args:
        values (numpy.ndarray): (rows, pixels) values inside the polygon
        weights (numpy.ndarray): (pixels,) integer weight of each pixel
        stats (iterable): names of stats in _STAT_FUNCTIONS
    Returns:
        list: one stats dict per row, with keys in _STAT_FUNCTIONS order
    """
    # one list of per-row results for each requested stat
    results_by_stat = {
        name: compute(values, weights)
        for name, compute in _STAT_FUNCTIONS.items()
        if name in stats
    }
    return [
        {name: results[row] for name, results in results_by_stat.items()}
        for row in range(values.shape[0])
    ]
