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
