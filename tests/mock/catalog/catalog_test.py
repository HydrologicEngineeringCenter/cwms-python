import pytest

import cwms.api
import cwms.catalog.catalog as catalog

_MOCK_ROOT = "https://mockwebserver.cwms.gov"

_LOCATIONS_JSON = {
    "page-size": 5000,
    "total": 1,
    "entries": [
        {
            "office": "SWT",
            "name": "FOSS",
            "public-name": "Foss Lake",
        }
    ],
}


@pytest.fixture(autouse=True)
def init_session():
    cwms.api.init_session(api_root=_MOCK_ROOT)


@pytest.fixture
def locations_mock(requests_mock):
    return requests_mock.get(f"{_MOCK_ROOT}/catalog/LOCATIONS", json=_LOCATIONS_JSON)


def test_get_locations_catalog_default(locations_mock):
    data = catalog.get_locations_catalog("SWT")

    assert data.json == _LOCATIONS_JSON
    assert data.df.loc[0, "public-name"] == "Foss Lake"
    assert locations_mock.call_count == 1
    assert locations_mock.last_request.qs == {"office": ["swt"], "page-size": ["5000"]}


def test_get_locations_catalog_positional_arguments(locations_mock):
    catalog.get_locations_catalog(
        "SWT", None, 10, "EN", "FOSS", "cat", "group", "SWT", "PROJECT"
    )

    assert locations_mock.last_request.qs == {
        "office": ["swt"],
        "page-size": ["10"],
        "units": ["en"],
        "like": ["foss"],
        "location-category-like": ["cat"],
        "location-group-like": ["group"],
        "bounding-office-like": ["swt"],
        "location-kind-like": ["project"],
    }


def test_get_locations_catalog_search_text(locations_mock):
    catalog.get_locations_catalog("SWT", search_text="foss AND lake")

    assert locations_mock.last_request.qs == {
        "office": ["swt"],
        "page-size": ["5000"],
        "search-text": ["foss and lake"],
    }


def test_get_locations_catalog_search_text_all_offices(locations_mock):
    catalog.get_locations_catalog(search_text="foss lake")

    assert locations_mock.last_request.qs == {
        "page-size": ["5000"],
        "search-text": ["foss lake"],
    }


def test_get_locations_catalog_search_text_is_kept_when_paging(requests_mock):
    first = {**_LOCATIONS_JSON, "next-page": "cursor"}
    pages = requests_mock.get(
        f"{_MOCK_ROOT}/catalog/LOCATIONS", [{"json": first}, {"json": _LOCATIONS_JSON}]
    )

    data = catalog.get_locations_catalog(search_text="foss lake")

    assert len(data.json["entries"]) == 2
    assert [request.qs.get("page") for request in pages.request_history] == [
        None,
        ["cursor"],
    ]
    assert all(
        request.qs["search-text"] == ["foss lake"] for request in pages.request_history
    )


@pytest.mark.parametrize("kwargs", [{}, {"office_id": None}, {"like": "FOSS"}])
def test_get_locations_catalog_requires_office_or_search_text(locations_mock, kwargs):
    with pytest.raises(ValueError, match="office"):
        catalog.get_locations_catalog(**kwargs)

    assert not locations_mock.called
