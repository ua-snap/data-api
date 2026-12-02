"""Routing tests for retired route synonyms and the temperature/precipitation catch-all.

These requests either never match a route (404) or render a documentation page,
so they make no per-request data calls. Requests carry no query string, because
an unknown query parameter is rejected with a 422 before routing happens.
"""

import pytest


@pytest.mark.parametrize(
    "url",
    [
        "/activelayer/64.8/-147.7",
        "/activelayer/64.8/-147.7/2000/2010",
        "/activelayer/jan/64.8/-147.7",
        "/activelayer/jan/64.8/-147.7/2000/2010",
        "/precipitation/jan/64.8/-147.7",
        "/precipitation/july/64.8/-147.7/2000/2010",
    ],
)
def test_catch_all_rejects_unserved_variables(client, url):
    """Only temperature and precipitation reach the catch-all, and only temperature with a month."""
    assert client.get(url).status_code == 404


@pytest.mark.parametrize(
    "url",
    [
        "/temperature/64.8/-147.7",
        "/precipitation/64.8/-147.7",
        "/temperature/64.8/-147.7/2000/2010",
        "/precipitation/64.8/-147.7/2000/2010",
        "/temperature/jan/64.8/-147.7",
        "/temperature/july/64.8/-147.7/2000/2010",
    ],
)
def test_catch_all_still_routes_served_variables(client, url):
    """The served catch-all forms keep reaching the catch-all view."""
    adapter = client.application.url_map.bind("localhost")
    endpoint, _ = adapter.match(url)
    assert endpoint == "routes.mmm_point_data_endpoint"


@pytest.mark.parametrize(
    "url",
    [
        "/eds/hydrology/64.8/-147.7",
        "/mmm/wet_days_per_year/all/point/64.8/-147.7",
        "/mmm/wet_days_per_year/all/point/64.8/-147.7/2000/2010",
    ],
)
def test_retired_data_synonyms_return_404(client, url):
    """Data spellings no app or documentation uses are no longer routed."""
    assert client.get(url).status_code == 404


@pytest.mark.parametrize(
    "url",
    [
        "/alfresco/area/",
        "/alfresco/local/",
        "/alfresco/flammability/",
        "/alfresco/flammability/point/",
        "/alfresco/veg_type/local/",
        "/beetles/point/",
        "/beetles/area/",
        "/boundary/area/",
        "/cusp/point/",
        "/degree_days/heating/",
        "/degree_days/below_zero/",
        "/degree_days/freezing_index/",
        "/degree_days/thawing_index/",
        "/elevation/point/",
        "/elevation/area/",
        "/era5wrf/point/",
        "/fire/point/",
        "/hydrology/point/",
        "/landfastice/point/",
        "/permafrost/point/",
        "/seaice/point/",
        "/temperature_anomalies/point/",
        "/taspr/point/",
        "/taspr/area/",
        "/temperature/",
        "/temperature/point/",
        "/precipitation/",
        "/precipitation/area/",
        "/wet_days_per_year/point",
        "/mmm/wet_days_per_year/",
        "/mmm/wet_days_per_year/point",
    ],
)
def test_retired_documentation_aliases_return_404(client, url):
    """Documentation pages answer only at their base URL."""
    assert client.get(url).status_code == 404


@pytest.mark.parametrize(
    "url",
    [
        "/alfresco/",
        "/beetles/",
        "/boundary/",
        "/cusp/",
        "/degree_days/",
        "/elevation/",
        "/era5wrf/",
        "/fire/",
        "/hydrology/",
        "/landfastice/",
        "/permafrost/",
        "/seaice/",
        "/taspr/",
        "/temperature_anomalies/",
        "/wet_days_per_year/",
    ],
)
def test_documentation_base_urls_render(client, url):
    """Each documentation page still renders at its base URL."""
    assert client.get(url).status_code == 200


def test_degree_days_data_route_survives_alias_removal(client):
    """Removing the /degree_days/heating/ doc alias leaves the heating data route in place."""
    adapter = client.application.url_map.bind("localhost")
    endpoint, args = adapter.match("/degree_days/heating/64.8/-147.7")
    assert endpoint == "routes.run_fetch_dd_point_data"
    assert args["var_ep"] == "heating"
