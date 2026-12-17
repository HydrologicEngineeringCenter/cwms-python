import threading
from datetime import datetime
from typing import Any, Dict, Optional

import pandas as pd
from pandas import DataFrame

import cwms.api as api
from cwms.cwms_types import JSON, Data


def get_timeseries_group(
    group_id: str,
    category_id: Optional[str] = None,
    category_office_id: Optional[str] = None,
    office_id: Optional[str] = None,
    group_office_id: Optional[str] = None,
) -> Data:
    """Retreives time series stored in the requested time series group

    Parameters
        ----------
            group_id: string
                Timeseries group whose data is to be included in the response.
            category_id: string
                The category id that contains the timeseries group.
            office_id: string
                The owning office of the timeseries assigned to the group whose data is to be included in the response.
            group_office_id: string
                Required. Specifies the owning office of the timeseries group.
            category_office_id: string
                Specifies the owning office of the timeseries group category.

        Returns
        -------
            cwms data type.  data.json will return the JSON output and data.df will return a dataframe
    """

    if not group_office_id:
        raise ValueError("Retrieving a timeseries group requires its owning office")

    endpoint = f"v2/timeseries/group/{group_office_id}/{group_id}"
    params = {
        "office": office_id,
        "category-id": category_id,
        "category-office-id": category_office_id,
    }

    response = api.get(endpoint=endpoint, params=params, api_version=1)
    return Data(response, selector="assigned-time-series")


def get_timeseries_groups(
    office_id: Optional[str] = None,
    include_assigned: Optional[bool] = True,
    timeseries_category_like: Optional[str] = None,
    timeseries_group_like: Optional[str] = None,
    category_office_id: Optional[str] = None,
    group_office_id: Optional[str] = None,
) -> Data:
    """
    Retreives a list of time series groups.

    Parameters
    ----------
        office_id: string
            Specifies the owning office of the timeseries assigned to the group(s).
            If not specified, group information for all assigned TS offices is returned.
        include_assigned: Boolean
            Include the assigned timeseries in the returned timeseries groups. (default: true)
        timeseries_category_like: string
            Posix regular expression matching against the timeseries category id
        timeseries_group_like: String
            Posix regular expression matching against the timeseries group id
        category_office_id: string
            Specifies the owning office of the timeseries group category
        group_office_id: string
            Required. Specifies the owning office of the timeseries group(s).
    Returns
    -------
        cwms data type.  data.json will return the JSON output and data.df will return a dataframe
    """

    if not group_office_id:
        raise ValueError("Retrieving timeseries groups requires their owning office")

    endpoint = f"v2/timeseries/group/{group_office_id}"
    params = {
        "office": office_id,
        "include-assigned": include_assigned,
        "timeseries-category-like": timeseries_category_like,
        "timeseries-group-like": timeseries_group_like,
        "category-office-id": category_office_id,
    }
    response = api.get(endpoint=endpoint, params=params, api_version=1)
    return Data(response)


def timeseries_group_df_to_json(
    data: pd.DataFrame,
    group_id: str,
    group_office_id: str,
    category_office_id: str,
    category_id: str,
) -> JSON:
    """
    Converts a dataframe to a json dictionary in the correct format.

    Parameters
    ----------
        data: pd.DataFrame
            Dataframe containing timeseries information.
        group_id: str
            The group ID for the timeseries.
        office_id: str
            The ID of the office associated with the specified timeseries.
        category_id: str
            The ID of the category associated with the group

    Returns
    -------
    JSON
        JSON dictionary of the timeseries data.
    """
    df = data.copy()
    required_columns = ["office-id", "timeseries-id"]
    optional_columns = ["alias-id", "attribute", "ts-code"]
    for column in required_columns:
        if column not in df.columns:
            raise TypeError(
                f"{column} is a required column in data when posting as a dataframe"
            )

    if df[required_columns].isnull().any().any():
        raise ValueError(
            f"Null/NaN values found in required columns: {required_columns}. "
        )

    # Fill optional columns with default values if missing
    if "alias-id" not in df.columns:
        df["alias-id"] = None
    if "attribute" not in df.columns:
        df["attribute"] = 0

    def normalize_optional_value(value: Any) -> Any:
        return None if pd.isna(value) else value

    # Replace NaN/NaT/NA with None for optional columns
    for column in optional_columns:
        if column in df.columns:
            df[column] = df[column].map(normalize_optional_value)

    # Build the list of time-series entries
    assigned_time_series = df.apply(
        lambda entry: {
            "office-id": entry["office-id"],
            "timeseries-id": entry["timeseries-id"],
            "alias-id": normalize_optional_value(entry["alias-id"]),
            "attribute": entry["attribute"],
            **(
                {"ts-code": normalize_optional_value(entry["ts-code"])}
                if "ts-code" in entry and pd.notna(entry["ts-code"])
                else {}
            ),
        },
        axis=1,
    ).tolist()

    # Construct the final JSON dictionary
    json_dict = {
        "office-id": group_office_id,
        "id": group_id,
        "time-series-category": {"office-id": category_office_id, "id": category_id},
        "assigned-time-series": assigned_time_series,
    }

    return json_dict


def timeseries_group_patch_df_to_json(
    group_id: str,
    group_office_id: str,
    category_office_id: str,
    category_id: str,
    assign_data: Optional[DataFrame] = None,
    unassign_data: Optional[DataFrame] = None,
) -> JSON:
    """Convert assignment and unassignment dataframes to a v2 group patch.

    Both dataframes require ``office-id`` and ``timeseries-id`` columns.
    Assignment rows may also contain ``alias-id``, ``ref-ts-id``, and
    ``attribute``. Unassignment rows use ``timeseries-id``, which is converted
    to the v2 membership ``name`` field.
    """
    if assign_data is None and unassign_data is None:
        raise ValueError("Provide data for timeseries to assign and/or unassign")

    def validate_data(data: DataFrame, name: str) -> None:
        if not isinstance(data, DataFrame):
            raise TypeError(f"{name} must be a pandas DataFrame")
        required_columns = ["office-id", "timeseries-id"]
        missing_columns = [column for column in required_columns if column not in data]
        if missing_columns:
            raise TypeError(f"{name} is missing required columns: {missing_columns}")
        if data[required_columns].isnull().any().any():
            raise ValueError(
                f"{name} contains null values in required columns: "
                f"{required_columns}"
            )

    membership: dict[str, list[JSON]] = {}
    if assign_data is not None:
        validate_data(assign_data, "assign_data")
        assignments = []
        for row in assign_data.to_dict(orient="records"):
            assigned: JSON = {
                "office-id": row["office-id"],
                "timeseries-id": row["timeseries-id"],
                "attribute": row.get("attribute", 0),
            }
            if pd.isna(assigned["attribute"]):
                assigned["attribute"] = 0
            for column in ("alias-id", "ref-ts-id"):
                value = row.get(column)
                if value is not None and not pd.isna(value):
                    assigned[column] = value
            assignments.append(assigned)
        membership["assign"] = assignments

    if unassign_data is not None:
        validate_data(unassign_data, "unassign_data")
        membership["unassign"] = [
            {"office-id": row["office-id"], "name": row["timeseries-id"]}
            for row in unassign_data.to_dict(orient="records")
        ]

    return {
        "office-id": group_office_id,
        "id": group_id,
        "time-series-category": {
            "office-id": category_office_id,
            "id": category_id,
        },
        "membership": membership,
    }


def store_timeseries_groups(
    data: JSON,
    fail_if_exists: Optional[bool] = True,
    ignore_nulls: Optional[bool] = True,
) -> None:
    """
    Create new TimeSeriesGroup
    Parameters
    ----------
        data: JSON dictionary
            Time Series data to be stored.
        fail_if_exists: Boolean Defualt = True
            Create will fail if provided ID already exists.
        ignore_nulls: Boolean Default = True
            Ignore null values in the request body. If fail_if_exists is False
            and ignore_nulls is False, an existing group's description or
            assigned time series list may be replaced with null/empty values
            from the request body.

    Returns
    -------
    None
    """

    if not isinstance(data, dict) or not data.get("office-id"):
        raise ValueError("Cannot store a timeseries group without its owning office")

    endpoint = f"v2/timeseries/group/{data['office-id']}"
    params = {"fail-if-exists": fail_if_exists, "ignore-nulls": ignore_nulls}

    return api.post(endpoint, data, params, api_version=1)


def update_timeseries_groups(
    data: JSON,
    group_id: str,
    office_id: str,
    collection_patch_strategy: Optional[str] = None,
    ignore_missing: Optional[bool] = None,
    ignore_nulls: Optional[bool] = True,
) -> None:
    """
    Updates the timeseries groups with the provided group ID and office ID.

    Parameters
    ----------
        group_id : str
            The group id of the timeseries group to be updates
        office_id : str
            The ID of the office associated with the timeseries group.
        collection_patch_strategy : str, optional
            Controls how membership.assign is applied. ``OVERWRITE`` replaces
            the group's assignments with the provided list; ``MERGE`` adds or
            updates only the listed assignments. If omitted, CDA's default is used.
        ignore_missing : bool, optional
            If true, do not fail when an assigned time series does not exist.
            If omitted, CDA's default of false is used.
        ignore_nulls : bool, optional
            If true, null values in the request body are ignored. Defaults to true.
        data: JSON dictionary
            Timeseries data to be stored.

    Returns
    -------
    None
    """
    if not group_id:
        raise ValueError("Cannot update a timeseries groups without an id")
    if not office_id:
        raise ValueError("Cannot update a timeseries groups without an office id")

    endpoint = f"v2/timeseries/group/{office_id}/{group_id}"
    params = {"ignore-nulls": ignore_nulls}
    if ignore_missing is not None:
        params["ignore-missing"] = ignore_missing
    if collection_patch_strategy is not None:
        params["collection-patch-strategy"] = collection_patch_strategy

    patch_data = data.copy()
    supplied_membership = patch_data.get("membership", {})
    if not isinstance(supplied_membership, dict):
        raise TypeError("membership must be a JSON object")
    membership = supplied_membership.copy()
    if "assigned-time-series" in patch_data:
        if "assign" in membership:
            raise ValueError(
                "Provide either assigned-time-series or membership.assign, not both"
            )
        membership["assign"] = patch_data.pop("assigned-time-series")

    if membership or "membership" in patch_data:
        patch_data["membership"] = membership

    api.patch(endpoint=endpoint, data=patch_data, params=params, api_version=1)


def delete_timeseries_group(
    group_id: str,
    category_id: str,
    office_id: str,
    cascade_delete: Optional[bool] = False,
) -> None:
    """Deletes requested time series group

    Parameters
        ----------
            group_id: string
                The time series group to be deleted
            category_id: string
                Specifies the time series category of the time series group to be deleted
            office_id: string
                Specifies the owning office of the time series group to be deleted
            cascade_delete: Boolean Default = False
                Specifies whether to unassign time series in this group before deleting.

        Returns
        -------
            None
    """

    endpoint = f"v2/timeseries/group/{office_id}/{group_id}"
    params = {
        "category-id": category_id,
        "cascade-delete": cascade_delete,
    }

    return api.delete(endpoint, params=params, api_version=1)
