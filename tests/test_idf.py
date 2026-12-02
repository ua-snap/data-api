import json
import math

import pytest

from routes import idf


def make_coverage_metadata():
    """A two-place, three-dataset stand-in for ngidf_places_fit's describe()."""
    probabilities = [round(1 - 1 / T, 3) for T in idf.idf_return_periods]
    k_table = {
        "ci_level_percent": 90.0,
        "probabilities": probabilities,
        "k_lower": {"31": [0.1] * len(probabilities)},
        "k_upper": {"31": [2.0] * len(probabilities)},
    }
    return {
        "metadata": {
            "axes": {
                "location": {"encoding": "{0: 'AK1', 1: 'AK2'}"},
                "dataset": {
                    "encoding": "{0: 'CESM_hist_LE2', 1: 'CESM_hist_LE4', "
                    "2: 'CESM_hist_ensemble_mean'}"
                },
                "variable": {"encoding": "{0: 'P', 1: 'W_veg'}"},
                "duration": {"encoding": "{0: 1, 1: 24}"},
            },
            "ci_k_table": json.dumps(k_table),
            "dataset_descriptions": "{}",
            "variable_descriptions": "{}",
            "date_created": "2026-11-24",
            "processing_code": "test",
        }
    }


@pytest.fixture
def info():
    return idf.parse_idf_coverage_info(make_coverage_metadata())


def raw_place(nodata_1h=True):
    """[dataset][variable][duration] cells; 1 h is nodata when asked."""
    member_a = "10 2 31"
    member_b = "14 4 31"
    ensemble = "12 3 null"
    one_h = "null null null" if nodata_1h else member_a
    return [
        [[one_h, member_a], [one_h, member_a]],
        [[one_h, member_b], [one_h, member_b]],
        [[one_h, ensemble], [one_h, ensemble]],
    ]


def test_curve_follows_gumbel_and_k_table(info):
    result = idf.package_idf_data("AK1", raw_place(), info)
    curve = result["data"]["ng"]["24h"]["cesm_historical_le2"]
    assert curve["n_fit"] == 31
    p = 1 - 1 / 100
    point = curve["return_periods"]["100"]
    assert point["depth"] == round(10 - 2 * math.log(-math.log(p)), 2)
    assert point["ci_lower"] == round(10 + 2 * 0.1, 2)
    assert point["ci_upper"] == round(10 + 2 * 2.0, 2)


def test_ensemble_mean_has_member_range_and_no_ci(info):
    result = idf.package_idf_data("AK1", raw_place(), info)
    ens = result["data"]["ng"]["24h"]["cesm_historical_ensemble_mean"]
    assert "n_fit" not in ens
    point = ens["return_periods"]["2"]
    assert "ci_lower" not in point
    p = 0.5
    a = 10 - 2 * math.log(-math.log(p))
    b = 14 - 4 * math.log(-math.log(p))
    assert point["member_min"] == round(min(a, b), 2)
    assert point["member_max"] == round(max(a, b), 2)


def test_nodata_durations_are_omitted(info):
    result = idf.package_idf_data("AK1", raw_place(), info)
    assert "1h" not in result["data"]["ng"]
    assert "24h" in result["data"]["precipitation"]


def test_all_nodata_place_returns_none(info):
    cell = "null null null"
    raw = [[[cell, cell], [cell, cell]] for _ in range(3)]
    assert idf.package_idf_data("AK2", raw, info) is None


def test_ensemble_members_match_window():
    names = [
        "CESM_hist_LE2",
        "CESM_hist_LE2_nearterm",
        "CESM_hist_LE4",
        "CESM_hist_ensemble_mean",
        "CESM_hist_ensemble_mean_nearterm",
    ]
    assert idf.ensemble_members("CESM_hist_ensemble_mean", names) == [
        "CESM_hist_LE2",
        "CESM_hist_LE4",
    ]
    assert idf.ensemble_members("CESM_hist_ensemble_mean_nearterm", names) == [
        "CESM_hist_LE2_nearterm"
    ]
    assert idf.ensemble_members("CESM_hist_LE2", names) == []


def test_route_rejects_bad_ids_and_unknown_places(client, monkeypatch, info):
    monkeypatch.setattr(idf, "_idf_coverage_info", info)
    assert client.get("/idf/ak1").status_code == 400
    assert client.get("/idf/AK999").status_code == 404


def test_route_returns_json_and_csv(client, monkeypatch, info):
    monkeypatch.setattr(idf, "_idf_coverage_info", info)

    async def fake_fetch(location_index):
        return raw_place()

    monkeypatch.setattr(idf, "fetch_idf_place", fake_fetch)
    response = client.get("/idf/AK1")
    assert response.status_code == 200
    assert response.get_json()["return_periods"] == idf.idf_return_periods

    response = client.get("/idf/AK1?format=csv")
    assert response.status_code == 200
    assert "depth_mm" in response.data.decode()
