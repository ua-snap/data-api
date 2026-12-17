import csv
import io
import json

from tests.json_compare import assert_json_allclose

FIXTURES = "tests/routes/azcot/point/json"


def load_fixture(name):
    with open(f"{FIXTURES}/{name}") as f:
        return json.load(f)


def test_azcot_point_fairbanks(client):
    """Tests /azcot/point/<lat>/<lon> at Fairbanks, AK."""
    response = client.get("/azcot/point/64.8378/-147.7164")
    assert response.status_code == 200
    assert_json_allclose(response.get_json(), load_fixture("azcot_point_fairbanks.json"))


def test_azcot_point_ocean(client):
    """Tests /azcot/point/<lat>/<lon> at an ocean point (Bering Strait); the coverage includes ocean cells."""
    response = client.get("/azcot/point/66.95/-165")
    assert response.status_code == 200
    actual_data = response.get_json()
    assert_json_allclose(actual_data, load_fixture("azcot_point_ocean.json"))
    assert actual_data["data"]["surface_type"]["values"]["season"] == "ocean"
    assert actual_data["data"]["verdict_SLc"]["values"]["season"] == "N/A"


def test_azcot_point_attu(client):
    """Tests /azcot/point/<lat>/<lon> at Attu, AK, which is south of the coverage (60-90 N)."""
    response = client.get("/azcot/point/52.8339/173.1794")
    assert response.status_code == 422


def test_azcot_point_dawson_city(client):
    """Tests /azcot/point/<lat>/<lon> at Dawson City, Yukon."""
    response = client.get("/azcot/point/64.0625/-139.431")
    assert response.status_code == 200
    assert_json_allclose(response.get_json(), load_fixture("azcot_point_dawson_city.json"))


def test_azcot_point_reykjavik(client):
    """Tests /azcot/point/<lat>/<lon> at Reykjavik, Iceland; this coverage is pan-Arctic in extent, so real data is expected."""
    response = client.get("/azcot/point/64.1466/-21.9426")
    assert response.status_code == 200
    assert_json_allclose(response.get_json(), load_fixture("azcot_point_reykjavik.json"))


def test_azcot_point_community(client):
    """Tests /azcot/point/<lat>/<lon>?community= at Fairbanks: same data as a plain query, community filled in."""
    response = client.get("/azcot/point/64.8378/-147.7164?community=AK124")
    assert response.status_code == 200
    actual_data = response.get_json()
    assert actual_data["metadata"]["community"]["id"] == "AK124"
    assert actual_data["metadata"]["community"]["name"].startswith("Fairbanks")
    assert_json_allclose(
        actual_data["data"], load_fixture("azcot_point_fairbanks.json")["data"]
    )


def test_azcot_point_unknown_community(client):
    """Tests /azcot/point/<lat>/<lon>?community= with an ID that is not a known community."""
    response = client.get("/azcot/point/64.8378/-147.7164?community=ZZ999")
    assert response.status_code == 400


def test_azcot_point_structure(client):
    """Every response has the same keys: all stats, the same period keys per stat, and metadata.community."""
    responses = [
        client.get(url).get_json()
        for url in [
            "/azcot/point/64.8378/-147.7164",
            "/azcot/point/66.95/-165",
            "/azcot/point/64.8378/-147.7164?community=AK124",
        ]
    ]
    first = responses[0]
    assert len(first["data"]) == 80
    assert first["metadata"]["community"] is None
    for data in responses:
        assert data.keys() == {"metadata", "data"}
        assert data["metadata"].keys() == {"community", "lat", "lon", "citation"}
        assert list(data["data"]) == list(first["data"])
        for stat, entry in data["data"].items():
            assert entry.keys() == {"description", "units", "values"}
            assert list(entry["values"]) == list(first["data"][stat]["values"])


def test_azcot_point_antimeridian(client):
    """Tests a longitude east of the coverage's last cell edge (179.875), which wraps to the cell at -180."""
    response = client.get("/azcot/point/65/179.95")
    assert response.status_code == 200
    actual_data = response.get_json()
    assert actual_data["metadata"]["lon"] == 179.95
    assert len(actual_data["data"]) == 80


def test_azcot_point_bad_latlon(client):
    """Tests non-numeric and out-of-range coordinates."""
    assert client.get("/azcot/point/abc/-147").status_code == 400
    assert client.get("/azcot/point/95/0").status_code == 400


def test_azcot_point_bad_params(client):
    """Tests unsupported GET parameters and values."""
    assert client.get("/azcot/point/64.8378/-147.7164?foo=1").status_code == 422
    assert client.get("/azcot/point/64.8378/-147.7164?format=xml").status_code == 422
    assert client.get("/azcot/point/64.8378/-147.7164?vars=t2_min").status_code == 422


def test_azcot_point_csv(client):
    """Tests /azcot/point/<lat>/<lon>?format=csv at Fairbanks, AK returns a parseable CSV."""
    response = client.get("/azcot/point/64.8378/-147.7164?format=csv")
    assert response.status_code == 200
    rows = list(csv.reader(io.StringIO(response.get_data(as_text=True))))
    assert len(rows) > 0
    header = [row for row in rows if not row[0].startswith("#")][0]
    assert header == [
        "stat_id",
        "description",
        "units",
        "season",
        "oct",
        "nov",
        "dec",
        "jan",
        "feb",
        "mar",
    ]
    data_rows = [row for row in rows if not row[0].startswith("#")][1:]
    assert len(data_rows) == 80
