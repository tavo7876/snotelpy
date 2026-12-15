import pandas as pd
import pytest
import xarray as xr
from unittest.mock import MagicMock, patch

from snotelpy.fetch import (
    _check_response,
    _fetch_data,
    fetch_snotel,
    get_stations,
    station_info,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _fake_response(status_code=200, json_data=None, text=""):
    """Build a stand-in for requests.Response."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.json.return_value = json_data if json_data is not None else []
    return resp


STATION_JSON = [
    {
        "stationTriplet": "602:CO:SNTL",
        "name": "Test Station",
        "latitude": 40.0,
        "longitude": -105.5,
        "elevation": 10000,
    }
]


# ============================================================
# Dataset structure  (no network — uses sample_dataset fixture)
# ============================================================

def test_returns_xarray_dataset(sample_dataset):
    assert isinstance(sample_dataset, xr.Dataset)


def test_dataset_has_correct_shape(sample_dataset):
    assert sample_dataset.sizes == {"time": 39, "station": 2}


def test_dataset_has_expected_variables(sample_dataset):
    assert "PREC" in sample_dataset.data_vars
    assert "WTEQ" in sample_dataset.data_vars


def test_station_coordinate_matches_input(sample_dataset):
    stations = list(sample_dataset.coords["station"].values)
    assert "602:CO:SNTL" in stations
    assert "936:CO:SNTL" in stations


def test_time_coordinate_starts_on_requested_date(sample_dataset):
    assert str(sample_dataset.coords["time"].values[0])[:10] == "2026-03-25"


def test_dataset_has_source_attribute(sample_dataset):
    assert sample_dataset.attrs["source"] == "USDA NRCS AWDB REST API"


def test_dataset_duration_attribute_is_uppercased(sample_dataset):
    assert sample_dataset.attrs["duration"] == "DAILY"


# ============================================================
# Value correctness  — known values from the mock payload
# ============================================================

def test_known_prec_value_lands_in_correct_grid_position(sample_dataset):
    # 602:CO:SNTL PREC on 2026-03-25 is 10.7 in the mock data
    val = sample_dataset["PREC"].sel(station="602:CO:SNTL", time="2026-03-25").item()
    assert val == pytest.approx(10.7)


def test_zero_value_is_not_treated_as_nan(sample_dataset):
    # 936:CO:SNTL WTEQ on 2026-03-31 is 0.0 — must not become NaN
    val = sample_dataset["WTEQ"].sel(station="936:CO:SNTL", time="2026-03-31").item()
    assert val == pytest.approx(0.0)


def test_second_station_prec_value_is_correct(sample_dataset):
    # 936:CO:SNTL PREC on 2026-03-25 is 6.9 in the mock data
    val = sample_dataset["PREC"].sel(station="936:CO:SNTL", time="2026-03-25").item()
    assert val == pytest.approx(6.9)


# ============================================================
# Error handling
# ============================================================

def test_http_error_raises_value_error(monkeypatch):
    mock = MagicMock()
    mock.status_code = 404
    mock.text = "Not Found"
    monkeypatch.setattr("snotelpy.fetch.requests.get", MagicMock(return_value=mock))
    with pytest.raises(ValueError, match="404"):
        _fetch_data(
            stations=["602:CO:SNTL"],
            elements=["PREC"],
            duration="DAILY",
            start_date="2026-03-25",
            end_date="2026-05-02",
        )


def test_empty_response_raises_value_error(monkeypatch):
    mock = MagicMock()
    mock.status_code = 200
    mock.json.return_value = []
    monkeypatch.setattr("snotelpy.fetch.requests.get", MagicMock(return_value=mock))
    with pytest.raises(ValueError):
        _fetch_data(
            stations=["602:CO:SNTL"],
            elements=["PREC"],
            duration="DAILY",
            start_date="2026-03-25",
            end_date="2026-05-02",
        )


def test_check_response_passes_on_200():
    _check_response(_fake_response(200))  # should not raise


def test_check_response_raises_on_500_with_empty_body():
    with pytest.raises(ValueError, match="status code 500"):
        _check_response(_fake_response(500, text=""))


@patch("snotelpy.fetch.requests.get")
def test_station_info_raises_valueerror_not_jsondecodeerror(mock_get):
    # Regression: a 500 with an empty body used to surface as JSONDecodeError.
    mock_get.return_value = _fake_response(500, text="")
    with pytest.raises(ValueError, match="status code 500"):
        station_info("663:CO:SNTL")


@patch("snotelpy.fetch.requests.get")
def test_get_stations_checks_status_before_parsing_json(mock_get):
    resp = _fake_response(500, text="")
    mock_get.return_value = resp
    with pytest.raises(ValueError, match="status code 500"):
        get_stations(station_triplets=["663:CO:SNTL"])
    resp.json.assert_not_called()


# ============================================================
# get_stations — hucs parameter
# ============================================================

@patch("snotelpy.fetch.requests.get")
def test_get_stations_omits_hucs_when_not_given(mock_get):
    # Regression: the default huc was stringified to "[]" / "None" and the API
    # rejected it ("hucs parameter contains invalid characters").
    mock_get.return_value = _fake_response(200, STATION_JSON)
    get_stations(station_triplets=["602:CO:SNTL"])
    params = mock_get.call_args.kwargs["params"]
    assert "hucs" not in params


@patch("snotelpy.fetch.requests.get")
def test_get_stations_sends_huc_as_string(mock_get):
    mock_get.return_value = _fake_response(200, STATION_JSON)
    get_stations(huc=101900)
    params = mock_get.call_args.kwargs["params"]
    assert params["hucs"] == "101900"


# ============================================================
# Input tolerance
# ============================================================

def test_lowercase_duration_accepted(monkeypatch, mock_api_response):
    monkeypatch.setattr("snotelpy.fetch.requests.get", MagicMock(return_value=mock_api_response))
    ds = _fetch_data(
        stations=["602:CO:SNTL", "936:CO:SNTL"],
        elements=["PREC", "WTEQ"],
        duration="daily",
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    assert isinstance(ds, xr.Dataset)


def test_duration_with_leading_whitespace_accepted(monkeypatch, mock_api_response):
    monkeypatch.setattr("snotelpy.fetch.requests.get", MagicMock(return_value=mock_api_response))
    ds = _fetch_data(
        stations=["602:CO:SNTL", "936:CO:SNTL"],
        elements=["PREC", "WTEQ"],
        duration=" DAILY ",
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    assert isinstance(ds, xr.Dataset)


# ============================================================
# fetch_snotel — single-call path (small request)
# ============================================================

def test_fetch_snotel_small_request_returns_dataset(monkeypatch, mock_api_response):
    monkeypatch.setattr("snotelpy.fetch.requests.get", MagicMock(return_value=mock_api_response))
    monkeypatch.setattr("snotelpy.fetch._chunkgen", MagicMock(return_value=(1, 100)))
    ds = fetch_snotel(
        stations=["602:CO:SNTL", "936:CO:SNTL"],
        elements=["PREC", "WTEQ"],
        duration="DAILY",
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    assert isinstance(ds, xr.Dataset)


# ============================================================
# fetch_snotel — huc routing and input validation
# ============================================================

@patch("snotelpy.fetch._fetch_data")
@patch("snotelpy.fetch._chunkgen", return_value=(1, 10))
@patch("snotelpy.fetch.get_stations")
def test_fetch_snotel_stations_only_does_not_resolve_huc(
    mock_get_stations, mock_chunkgen, mock_fetch_data
):
    # Regression: `huc = []` made `if huc is not None` always True, so every
    # call replaced the user's stations with all SNOTEL stations.
    fetch_snotel(
        stations=["602:CO:SNTL"],
        elements=["WTEQ"],
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    mock_get_stations.assert_not_called()
    assert mock_fetch_data.call_args.kwargs["stations"] == ["602:CO:SNTL"]


@patch("snotelpy.fetch._fetch_data")
@patch("snotelpy.fetch._chunkgen", return_value=(1, 10))
@patch("snotelpy.fetch.get_stations")
def test_fetch_snotel_huc_passes_resolved_triplets(
    mock_get_stations, mock_chunkgen, mock_fetch_data
):
    mock_get_stations.return_value = pd.DataFrame(
        {"stationTriplet": ["1:CO:SNTL", "2:CO:SNTL"]}
    )
    fetch_snotel(
        huc="101900",
        elements=["WTEQ"],
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    assert str(mock_get_stations.call_args.kwargs["huc"]) == "101900"
    assert mock_fetch_data.call_args.kwargs["stations"] == ["1:CO:SNTL", "2:CO:SNTL"]


def test_fetch_snotel_empty_elements_raises():
    with pytest.raises(ValueError, match="elements"):
        fetch_snotel(stations=["602:CO:SNTL"], elements=[])


def test_fetch_snotel_no_stations_or_huc_raises():
    with pytest.raises(ValueError, match="stations or huc"):
        fetch_snotel(elements=["WTEQ"])


# ============================================================
# Integration  (hits the real AWDB API — requires network)
# ============================================================

@pytest.mark.integration
def test_integration_fetch_returns_dataset():
    ds = _fetch_data(
        stations=["602:CO:SNTL"],
        elements=["PREC"],
        duration="MONTHLY",
        start_date="2000-01-01",
        end_date="2001-01-01",
    )
    assert isinstance(ds, xr.Dataset)


@pytest.mark.integration
def test_integration_fetch_has_correct_variable():
    ds = _fetch_data(
        stations=["602:CO:SNTL"],
        elements=["PREC"],
        duration="MONTHLY",
        start_date="2000-01-01",
        end_date="2001-01-01",
    )
    assert "PREC" in ds.data_vars


@pytest.mark.integration
def test_integration_fetch_HUC_correctly():
    ds = fetch_snotel(
        huc="101900",
        elements=["PREC", "WTEQ"],
        duration="DAILY",
        start_date="2026-03-25",
        end_date="2026-05-02",
    )
    assert isinstance(ds, xr.Dataset)
    assert ds.sizes["station"] > 0
    assert "PREC" in ds.data_vars
    assert "WTEQ" in ds.data_vars
    assert all(t.endswith(":SNTL") for t in ds.station.values)


@pytest.mark.integration
def test_integration_fetch_HUC_with_coords():
    ds = fetch_snotel(
        huc="101900",
        elements=["WTEQ"],
        duration="DAILY",
        start_date="2026-03-25",
        end_date="2026-05-02",
        include_coords=True,
    )
    for coord in ("latitude", "longitude", "elevation"):
        assert coord in ds.coords
        assert ds[coord].sizes["station"] == ds.sizes["station"]