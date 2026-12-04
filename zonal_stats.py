"""A module to compute zonal statistics for a polygon with the Zonal Oversampling Process (ZOP).
Read more about ZOP here: https://github.com/ua-snap/zonal_stats

ZOP resamples the grid to a finer one by nearest neighbor and takes stats over the finer pixels
inside the polygon. Each finer pixel copies one native pixel, so this module gets the same stats
from native pixels weighted by how many in-polygon finer pixels copy them, without building the
finer array.
"""

import logging
import warnings
import numpy as np
import xarray as xr
from rasterio.features import rasterize
from rasterio.crs import CRS
from flask import render_template

logger = logging.getLogger(__name__)


def get_scale_factor(grid_cell_area, polygon_area):
    """Calculate the scale factor for a given grid cell area and polygon area. Inputs must be in the same units.
    Args:
        grid_cell_area (float): area of a grid cell
        polygon_area (float): area of a polygon
    Returns:
        int: scale factor, rounded up to the nearest integer
    """

    if grid_cell_area <= 0:
        return render_template("500/server_error.html"), 500

    def hyp_function(x, m, b, c, h):
        y = (m * x + b) / (x - c) + h
        return y

    x = polygon_area / grid_cell_area
    m = 0
    b = 350
    c = -24
    h = 1

    scale_factor = np.ceil(hyp_function(x, m, b, c, h))[0]
    return int(scale_factor)


def rasterize_polygon(da_i, x_dim, y_dim, polygon):
    """Rasterize a polygon to the same shape as the dataset.
    Args:
        da_i (xarray.DataArray): xarray data array on the grid to rasterize onto, here the oversampled grid
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        polygon (shapely.Polygon): polygon to rasterize. Must be in the same CRS as the dataset.
    Returns:
        rasterized_polygon_array (numpy.ndarray): 2D numpy array with the rasterized polygon
    """
    rasterized_polygon_array = rasterize(
        [(polygon.geometry.iloc[0], 1)],
        out_shape=(
            da_i[y_dim].values.shape[0],
            da_i[x_dim].values.shape[0],
        ),  # must be YX order for numpy array!
        transform=da_i.rio.transform(
            recalc=True
        ),  # must recalc from the coordinates, otherwise a stored native transform is used and the rasterized polygon is not aligned
        fill=0,
        all_touched=False,
    )

    return rasterized_polygon_array


def _oversampled_coords(ds, x_dim, y_dim, scale_factor):
    """Evenly spaced oversampled coordinates spanning the native first and last coordinates."""
    new_x = np.linspace(
        ds[x_dim][0].item(), ds[x_dim][-1].item(), ds.sizes[x_dim] * scale_factor
    )
    new_y = np.linspace(
        ds[y_dim][0].item(), ds[y_dim][-1].item(), ds.sizes[y_dim] * scale_factor
    )
    return new_x, new_y


def oversampled_polygon_mask(ds, x_dim, y_dim, scale_factor, polygon):
    """Rasterize a polygon onto the oversampled grid without oversampling any data.

    Args:
        ds (xarray.Dataset or xarray.DataArray): data at native resolution
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): oversampling multiplier
        polygon (geopandas.GeoDataFrame): polygon in the same CRS as the data
    Returns:
        numpy.ndarray: 2D (y, x) array, 1 inside the polygon and 0 outside
    """
    new_x, new_y = _oversampled_coords(ds, x_dim, y_dim, scale_factor)
    grid = xr.DataArray(
        np.broadcast_to(np.uint8(0), (new_y.size, new_x.size)),
        dims=(y_dim, x_dim),
        coords={y_dim: new_y, x_dim: new_x},
    )
    grid = grid.rio.set_spatial_dims(x_dim, y_dim)
    return rasterize_polygon(grid, x_dim, y_dim, polygon)


def _source_indices(ds, dim, new_coords):
    """Index of the native pixel that nearest-neighbor interpolation copies to each new coordinate."""
    index = xr.DataArray(
        np.arange(ds.sizes[dim], dtype=np.float64), dims=dim, coords={dim: ds[dim]}
    )
    picked = index.interp(method="nearest", coords={dim: new_coords}).values
    return picked.astype(np.int64)


def native_pixel_weights(ds, x_dim, y_dim, scale_factor, polygon_array):
    """Count, for each native pixel, the oversampled in-polygon pixels that copy it.

    Taking the stats of native pixels with these weights gives the stats of the
    oversampled pixels inside the polygon, without building the oversampled array.

    Args:
        ds (xarray.Dataset or xarray.DataArray): data at native resolution
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): oversampling multiplier
        polygon_array (numpy.ndarray): 2D (y, x) polygon mask on the oversampled grid
    Returns:
        numpy.ndarray: 2D (y, x) integer weights at native resolution
    """
    new_x, new_y = _oversampled_coords(ds, x_dim, y_dim, scale_factor)
    ix = _source_indices(ds, x_dim, new_x)
    iy = _source_indices(ds, y_dim, new_y)
    nx, ny = ds.sizes[x_dim], ds.sizes[y_dim]
    flat_index = iy[:, None] * nx + ix[None, :]
    inside = polygon_array == 1
    weights = np.bincount(flat_index[inside], minlength=ny * nx)
    return weights.reshape(ny, nx)


def _checked_scale_factor(polygon, dataset, crs, x_dim, y_dim):
    """Check the polygon and dataset CRS, set the dataset's spatial info, and get the scale factor.

    Returns:
        tuple: (error response or None, scale factor or None)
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
    spatial_resolution = dataset.rio.resolution()
    grid_cell_area_m2 = abs(spatial_resolution[0]) * abs(spatial_resolution[1])
    return None, get_scale_factor(grid_cell_area_m2, polygon.area)


def _non_spatial_dims(da, x_dim, y_dim):
    return [dim for dim in da.dims if dim not in (x_dim, y_dim)]


def _rows_for_combinations(da, other_dims, dimension_combinations):
    """Row of each combination once the non-spatial dims are flattened, in C order."""
    if not other_dims:
        return np.zeros(len(dimension_combinations), dtype=np.int64)
    positions = np.array(
        [
            [da.indexes[dim].get_loc(combo[dim]) for dim in other_dims]
            for combo in dimension_combinations
        ]
    )
    shape = [da.sizes[dim] for dim in other_dims]
    return np.ravel_multi_index(positions.T, shape)


def _weighted_means(values, weights):
    """NaN-skipping weighted means of each row, accumulated in float64.

    Args:
        values (numpy.ndarray): (rows, pixels) values inside the polygon
        weights (numpy.ndarray): (pixels,) integer weight of each pixel
    Returns:
        numpy.ndarray: (rows,) float64 means, NaN where a row has no valid value
    """
    valid = ~np.isnan(values)
    w = weights.astype(np.float64)
    sums = np.sum(np.where(valid, values, 0) * w, axis=-1)
    with np.errstate(invalid="ignore", divide="ignore"):
        return sums / (valid @ w)


def _weighted_stats_for_rows(values, weights, stats):
    """Requested stats for each row of weighted in-polygon values.

    `count` includes NaN pixels; min and max skip NaN; an empty or all-NaN row gives NaN
    stats; unique values come back sorted with a single NaN key, and `{}` when empty.

    Args:
        values (numpy.ndarray): (rows, pixels) values inside the polygon
        weights (numpy.ndarray): (pixels,) integer weight of each pixel
        stats (iterable): any of "mean", "count", "min", "max", "unique_values_and_counts"
    Returns:
        list: one stats dict per row, with keys in that order
    """
    n_rows, n_pixels = values.shape
    results = [{} for _ in range(n_rows)]

    def as_float(value):
        return float(value) if not np.isnan(value) else np.nan

    def per_row(key, row_values):
        for result, value in zip(results, row_values):
            result[key] = value

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=RuntimeWarning)
        if "mean" in stats:
            per_row("mean", [as_float(m) for m in _weighted_means(values, weights)])
        if "count" in stats:
            per_row("count", [int(weights.sum())] * n_rows)
        for key, reduce in (("min", np.nanmin), ("max", np.nanmax)):
            if key in stats:
                if n_pixels == 0:
                    per_row(key, [np.nan] * n_rows)
                else:
                    per_row(key, [as_float(v) for v in reduce(values, axis=-1)])

    if "unique_values_and_counts" in stats:
        unique_values, inverse = np.unique(values, return_inverse=True)
        n_unique = unique_values.size
        cells = np.repeat(np.arange(n_rows), n_pixels) * n_unique + inverse.ravel()
        counts = np.bincount(
            cells, weights=np.tile(weights, n_rows), minlength=n_rows * n_unique
        ).reshape(n_rows, n_unique)
        per_row(
            "unique_values_and_counts",
            [
                {float(unique_values[j]): int(row[j]) for j in np.flatnonzero(row)}
                for row in counts
            ],
        )

    return results


def _weighted_native_pixels(da, weights, x_dim, y_dim):
    """In-polygon native pixels as (rows, pixels) with their weights.

    Values take the dtype nearest-neighbor interpolation would give them: integers become float64.
    """
    other_dims = _non_spatial_dims(da, x_dim, y_dim)
    arr = da.transpose(*other_dims, y_dim, x_dim).values
    if not np.issubdtype(arr.dtype, np.floating):
        arr = arr.astype(np.float64)
    used = weights > 0
    pixels = arr[..., used].reshape(int(np.prod(arr.shape[:-2])), int(used.sum()))
    return other_dims, pixels, weights[used]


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
    """Compute zonal stats from native-resolution pixels, each weighted by the oversampled in-polygon pixels that copy it.

    Gives the same stats as the oversampling process without building the oversampled array.

    Args:
        polygon (geopandas.GeoDataFrame): polygon to compute zonal statistics for. Must be in the same CRS as the dataset.
        dataset (xarray.DataSet): xarray dataset returned from fetching a bbox from a coverage
        crs (str): coordinate reference system of the dataset. Must be in the same CRS as the polygon.
        dimension_combinations (list): list of dicts, each mapping every non-spatial dimension name to a coordinate value
        var_name (str): name of the variable. Default is "Gray", the default name used when ingesting into Rasdaman.
        x_dim (str): name of the x dimension. Default is "X".
        y_dim (str): name of the y dimension. Default is "Y".
        stats (iterable): stats to compute: any of "mean", "count", "min", "max", "unique_values_and_counts"
    Returns:
        list: list of tuples (dimension combo, zonal_stats_dict), in the order of dimension_combinations
    """
    error, scale_factor = _checked_scale_factor(polygon, dataset, crs, x_dim, y_dim)
    if error:
        return error

    mask = oversampled_polygon_mask(dataset, x_dim, y_dim, scale_factor, polygon)
    weights = native_pixel_weights(dataset, x_dim, y_dim, scale_factor, mask)

    da = dataset[var_name]
    other_dims, pixels, pixel_weights = _weighted_native_pixels(
        da, weights, x_dim, y_dim
    )
    rows = _rows_for_combinations(da, other_dims, dimension_combinations)

    return list(
        zip(
            dimension_combinations,
            _weighted_stats_for_rows(pixels[rows], pixel_weights, stats),
        )
    )


def zonal_means_weighted(ds, var_name, x_dim, y_dim, scale_factor, polygon_array):
    """Zonal means from native-resolution pixels weighted by an oversampled polygon mask.

    Gives the means of the oversampled pixels inside the polygon, without oversampling the data.

    Args:
        ds (xarray.Dataset): dataset at native resolution
        var_name (str): name of the variable
        x_dim (str): name of the x dimension
        y_dim (str): name of the y dimension
        scale_factor (int): oversampling multiplier the mask was built with
        polygon_array (numpy.ndarray): 2D polygon mask on the oversampled grid
    Returns:
        list: means nested in the order of the non-spatial dims (a flat list for a time series)
    """
    weights = native_pixel_weights(ds, x_dim, y_dim, scale_factor, polygon_array)
    da = ds[var_name]
    other_dims, pixels, pixel_weights = _weighted_native_pixels(
        da, weights, x_dim, y_dim
    )
    means = _weighted_means(pixels, pixel_weights)
    return means.reshape([da.sizes[dim] for dim in other_dims]).tolist()
