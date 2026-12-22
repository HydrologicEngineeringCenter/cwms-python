import concurrent.futures
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from pandas import DataFrame
from requests.exceptions import ConnectionError, Timeout

import cwms.api as api
from cwms.catalog.catalog import get_ts_extents
from cwms.cwms_types import JSON, Data

logger = logging.getLogger(__name__)

_DEFAULT_CHUNK_DAYS = 365
_MIN_INTERVAL_MINUTES = 2
_FINE_INTERVAL_MINUTES = 15
_FINE_INTERVAL_CHUNK_DAYS = 365
_HOURLY_CHUNK_DAYS = 365
_SIX_HOURLY_CHUNK_DAYS = 1460
_COARSE_INTERVAL_CHUNK_DAYS = 2920
_INTERVAL_PATTERN = re.compile(
    r"^(?P<count>\d+)(?P<unit>"
    r"Minute|Minutes|Hour|Hours|Day|Days|"
    r"Week|Weeks|Month|Months|Year|Years)$"
)
_INTERVAL_MINUTES = {
    "Minute": 1,
    "Minutes": 1,
    "Hour": 60,
    "Hours": 60,
    "Day": 24 * 60,
    "Days": 24 * 60,
    "Week": 7 * 24 * 60,
    "Weeks": 7 * 24 * 60,
    "Month": 30 * 24 * 60,
    "Months": 30 * 24 * 60,
    "Year": 365 * 24 * 60,
    "Years": 365 * 24 * 60,
}


def get_timeseries_chunk_size(ts_id: str) -> timedelta:
    """Return the default request chunk size for a time series interval.

    Local regular time series intervals, such as ``~15Minutes``, use the same
    chunk size as their regular interval. Unrecognized intervals retain the
    conservative default used for 15-minute through hourly data.
    """
    ts_id_parts = ts_id.split(".")
    if len(ts_id_parts) < 4:
        return timedelta(days=_DEFAULT_CHUNK_DAYS)

    interval = ts_id_parts[3].removeprefix("~")
    match = _INTERVAL_PATTERN.fullmatch(interval)
    if match is None:
        return timedelta(days=_DEFAULT_CHUNK_DAYS)

    interval_minutes = (
        int(match.group("count")) * _INTERVAL_MINUTES[match.group("unit")]
    )
    if interval_minutes < _MIN_INTERVAL_MINUTES:
        return timedelta(days=_DEFAULT_CHUNK_DAYS)

    # These bands balance request overhead and response size based on production
    # CDA timings. Fine intervals scale toward about 35,000 expected values.
    if interval_minutes < _FINE_INTERVAL_MINUTES:
        chunk_days = max(
            1,
            round(
                _FINE_INTERVAL_CHUNK_DAYS * interval_minutes / _FINE_INTERVAL_MINUTES
            ),
        )
    elif interval_minutes <= 60:
        chunk_days = _HOURLY_CHUNK_DAYS
    elif interval_minutes <= 6 * 60:
        chunk_days = _SIX_HOURLY_CHUNK_DAYS
    else:
        chunk_days = _COARSE_INTERVAL_CHUNK_DAYS

    return timedelta(days=chunk_days)


def get_multi_timeseries_df(
    ts_ids: list[str],
    office_id: str,
    unit: Optional[str] = "EN",
    begin: Optional[datetime] = None,
    end: Optional[datetime] = None,
    melted: Optional[bool] = False,
    max_workers: Optional[int] = 30,
) -> DataFrame:
    """gets multiple timeseries and stores into a single dataframe

    Parameters
    ----------
        ts_ids: list
            a list of timeseries to get.  If the timeseries is a versioned timeseries then separate the ts_id from the
            version_date using a :.  Example "OMA.Stage.Inst.6Hours.0.Fcst-MRBWM-GRFT:2024-04-22 07:00:00-05:00".  Make
            sure that the version date include the timezone offset if not in UTC.
        office_id: string
            The owning office of the time series(s).
        unit: string, optional, default is EN
            The unit or unit system of the response. Defaults to EN. Valid values
            for the unit field are:
                1. EN. English unit system.
                2. SI. SI unit system.
                3. Other.
        begin: datetime, optional, default is None
            Start of the time window for data to be included in the response. If this field is
            not specified, any required time window begins 24 hours prior to the specified
            or default end time. Any timezone information should be passed within the datetime
            object. If no timezone information is given, default will be UTC.
        end: datetime, optional, default is None
            End of the time window for data to be included in the response. If this field is
            not specified, any required time window ends at the current time. Any timezone
            information should be passed within the datetime object. If no timezone information
            is given, default will be UTC.
        melted: Boolean, optional, default is false
            if set to True a melted dataframe will be provided. By default a multi-index column dataframe will be
            returned.
        max_workers: Int, Optional, default is None
            It is a number of Threads aka size of pool in concurrent.futures.ThreadPoolExecutor. From 3.8 onwards
            default value is min(32, os.cpu_count() + 4). Out of these 5 threads are preserved for I/O bound task.


        Returns
        -------
            dataframe
    """

    def get_ts_ids(ts_id: str) -> Any:
        if ":" in ts_id:
            ts_id, version_date = ts_id.split(":", 1)
            version_date_dt = pd.to_datetime(version_date)
        else:
            version_date_dt = None
        data = get_timeseries(
            ts_id=ts_id,
            office_id=office_id,
            unit=unit,
            begin=begin,
            end=end,
            version_date=version_date_dt,
            multithread=False,
        )
        result_dict = {
            "ts_id": ts_id,
            "unit": data.json["units"],
            "version_date": version_date_dt,
            "values": data.df,
        }
        return result_dict

    logger.debug(
        "Fetching %s time series with up to %s workers", len(ts_ids), max_workers
    )
    failures: list[tuple[str, Exception]] = []
    result_dict = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [(ts_id, executor.submit(get_ts_ids, ts_id)) for ts_id in ts_ids]
        for ts_id, future in futures:
            try:
                result_dict.append(future.result())
            except Exception as error:
                failures.append((ts_id, error))
    if failures:
        raise api.BatchError(
            f"{len(failures)} time series failed to fetch:", failures
        ) from failures[0][1]

    data = pd.DataFrame()
    for row in result_dict:
        temp_df = row["values"]
        temp_df = temp_df.assign(ts_id=row["ts_id"], units=row["unit"])
        if "version_date" in row.keys():
            temp_df = temp_df.assign(version_date=row["version_date"])
        temp_df.dropna(how="all", axis=1, inplace=True)
        data = pd.concat([data, temp_df], ignore_index=True)

    if not melted and "date-time" in data.columns:
        cols = ["ts_id", "units"]
        if "version_date" in data.columns:
            cols.append("version_date")
            data["version_date"] = data["version_date"].dt.strftime(
                "%Y-%m-%d %H:%M:%S%z"
            )
            data["version_date"] = (
                data["version_date"].str[:-2] + ":" + data["version_date"].str[-2:]
            )
            data.fillna({"version_date": ""}, inplace=True)
        data = data.pivot(index="date-time", columns=cols, values="value")

    return data


def chunk_timeseries_time_range(
    begin: datetime, end: datetime, chunk_size: timedelta
) -> List[Tuple[datetime, datetime]]:
    """
    Splits a time range into smaller chunks.

    Parameters
    ----------
    begin : datetime
        The start of the time range.
    end : datetime
        The end of the time range.
    chunk_size : timedelta
        The size of each chunk.

    Returns
    -------
    List[Tuple[datetime, datetime]]
        A list of tuples, where each tuple represents the start and end of a chunk.
    """
    if chunk_size <= timedelta(0):
        raise ValueError("chunk_size must be greater than zero")

    chunks = []
    current = begin
    while current < end:
        next_chunk = min(current + chunk_size, end)
        chunks.append((current, next_chunk))
        current = next_chunk
    return chunks


def get_timeseries_chunk(
    selector: str, endpoint: str, param: Dict[str, Any], begin: datetime, end: datetime
) -> Data:
    param["begin"] = begin.isoformat() if begin else None
    param["end"] = end.isoformat() if end else None
    response = api.get_with_paging(selector=selector, endpoint=endpoint, params=param)
    return Data(response, selector=selector)


# Number of attempts for a single chunked timeseries request. CDA occasionally
# returns 500s caused by connection-pool exhaustion that succeed on retry; 500
# is intentionally not in the session-level status_forcelist (see PR #282), so
# we retry here, scoped to the chunked store/fetch paths only.
_CHUNK_ATTEMPTS = 6


def _call_with_retry(fn: Any, *args: Any, attempts: int = _CHUNK_ATTEMPTS) -> Any:
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for i in range(attempts):
        try:
            return fn(*args)
        except (api.ApiError, ConnectionError, Timeout) as e:
            status_code = getattr(getattr(e, "response", None), "status_code", None)
            if isinstance(e, api.ApiError) and status_code not in {
                429,
                500,
                502,
                503,
                504,
            }:
                raise
            if i == attempts - 1:
                raise
            logger.warning(f"chunk attempt {i + 1}/{attempts} failed: {e}")


def fetch_timeseries_chunks(
    chunks: List[Tuple[datetime, datetime]],
    params: Dict[str, Any],
    selector: str,
    endpoint: str,
    max_workers: int,
) -> List[Data]:
    results: List[Data] = []
    errors: list[tuple[str, Exception]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_chunk = {
            executor.submit(
                _call_with_retry,
                get_timeseries_chunk,
                selector,
                endpoint,
                params.copy(),
                chunk_start,
                chunk_end,
            ): (chunk_start, chunk_end)
            for chunk_start, chunk_end in chunks
        }

        for future in concurrent.futures.as_completed(future_to_chunk):
            chunk_start, chunk_end = future_to_chunk[future]
            try:
                results.append(future.result())
            except Exception as e:
                error_msg = (
                    f"Failed to fetch data from {chunk_start} to {chunk_end}: {e}"
                )
                logger.debug(error_msg)
                errors.append(
                    (f"Failed to fetch data from {chunk_start} to {chunk_end}", e)
                )

    if errors:
        raise api.BatchError(
            f"{len(errors)} of {len(chunks)} chunk(s) failed to fetch:", errors
        ) from errors[0][1]

    return results


def combine_timeseries_results(results: List[Data], trim: bool = False) -> Data:
    """
    Combines the results from multiple chunks into a single cwms Data object.

    Parameters
    ----------
    results : list
        List of cwms Data objects returned from the executor.

    Returns
    -------
    cwms Data
        Combined cwms Data object with merged DataFrame and updated JSON metadata.
    """
    # Extract DataFrames from each cwms data object
    dataframes = [result.df for result in results]

    # Combine all DataFrames into one
    combined_df = pd.concat(dataframes, ignore_index=True)

    # Sort the combined DataFrame by 'date-time'
    combined_df.sort_values(by="date-time", inplace=True)

    # Drop duplicate rows based on 'date-time' (if necessary)
    combined_df.drop_duplicates(subset="date-time", inplace=True)
    combined_df.reset_index(drop=True, inplace=True)

    # CDA trimming applies to the requested range. Applying it to each chunk
    # independently can remove scheduled missing values at internal boundaries.
    if trim and not combined_df.empty:
        populated = combined_df["value"].notna()
        if populated.any():
            populated_positions = populated.to_numpy().nonzero()[0]
            first = int(populated_positions[0])
            last = int(populated_positions[-1]) + 1
            combined_df = combined_df.iloc[first:last].copy()
        else:
            combined_df = combined_df.iloc[0:0].copy()

    # Extract metadata from the first result (assuming all chunks share the same metadata)
    combined_json = results[0].json

    # Update metadata to reflect the combined time range
    if not combined_df.empty:
        combined_json["begin"] = combined_df["date-time"].min().isoformat()
        combined_json["end"] = combined_df["date-time"].max().isoformat()
    combined_json["total"] = len(combined_df)

    combined_df["date-time"] = combined_df["date-time"].apply(
        lambda x: int(pd.Timestamp(x).timestamp() * 1000)
    )
    combined_df["date-time"] = combined_df["date-time"].astype("Int64")
    combined_df = combined_df.reindex(columns=["date-time", "value", "quality-code"])

    # Replace NaN in value column with None so they serialize as JSON null
    # rather than the invalid JSON literal NaN.
    combined_df["value"] = (
        combined_df["value"]
        .astype(object)
        .where(combined_df["value"].notna(), other=None)
    )
    # Update the "values" key in the JSON to include the combined data
    combined_json["values"] = combined_df.values.tolist()

    # Return a new cwms Data object with the combined DataFrame and updated metadata
    return Data(combined_json, selector="values")


def validate_dates(
    begin: Optional[datetime] = None, end: Optional[datetime] = None
) -> Tuple[datetime, datetime]:
    # Ensure `begin` and `end` are valid datetime objects
    begin = begin or datetime.now(tz=timezone.utc) - timedelta(
        days=1
    )  # Default to 24 hours ago
    end = end or datetime.now(tz=timezone.utc)
    # assign UTC tz
    begin = begin.replace(tzinfo=timezone.utc)
    end = end.replace(tzinfo=timezone.utc)
    return begin, end


def get_timeseries(
    ts_id: str,
    office_id: str,
    unit: Optional[str] = "EN",
    datum: Optional[str] = None,
    begin: Optional[datetime] = None,
    end: Optional[datetime] = None,
    page_size: Optional[int] = -1,
    version_date: Optional[datetime] = None,
    trim: Optional[bool] = True,
    multithread: Optional[bool] = True,
    max_workers: int = 20,
    max_days_per_chunk: Optional[int] = None,
) -> Data:
    """Retrieves time series values from a specified time series and time window.  Value date-times
    obtained are always in UTC.

    Parameters
    ----------
        ts_id: string
            Name of the time series whose data is to be included in the response.
        office_id: string
            The owning office of the time series.
        unit: string, optional, default is EN
            The unit or unit system of the response. Defaults to EN. Valid values
            for the unit field are:
                1. EN. English unit system.
                2. SI. SI unit system.
                3. Other.
        datum: string, optional, default is None
            The elevation datum of the response. This field affects only elevation location
            levels. Valid values for this field are:
                1. NAVD88.
                2. NGVD29.
        begin: datetime, optional, default is None
            Start of the time window for data to be included in the response. If this field is
            not specified, any required time window begins 24 hours prior to the specified
            or default end time. Any timezone information should be passed within the datetime
            object. If no timezone information is given, default will be UTC.
        end: datetime, optional, default is None
            End of the time window for data to be included in the response. If this field is
            not specified, any required time window ends at the current time. Any timezone
            information should be passed within the datetime object. If no timezone information
            is given, default will be UTC.
        page_size: int, optional, default is -1: Specifies the number of records to obtain in
            a single call. A value of -1 disables paging.
        version_date: datetime, optional, default is None
            Version date of time series values being requested. If this field is not specified and
            the timeseries is versioned, the query will return the max aggregate for the time period.
        trim: boolean, optional, default is True
            Specifies whether to trim missing values from the beginning and end of the retrieved values.
        multithread: boolean, optional, default is True
            Specifies whether to retrieve time series chunks concurrently.
        max_workers: integer, default is 20
            The maximum number of worker threads used for concurrent requests.
        max_days_per_chunk: integer, optional, default is None
            The maximum number of days included in each request. By default,
            the chunk size is selected from the time series interval.
    Returns
    -------
        cwms data type.  data.json will return the JSON output and data.df will return a dataframe. dates are all in UTC
    """
    if max_days_per_chunk is not None and max_days_per_chunk <= 0:
        raise ValueError("max_days_per_chunk must be greater than zero")

    selector = "values"
    endpoint = "timeseries"
    params = {
        "office": office_id,
        "name": ts_id,
        "unit": unit,
        "datum": datum,
        "begin": begin.isoformat() if begin else None,
        "end": end.isoformat() if end else None,
        "page-size": page_size,
        "page": None,
        "version-date": version_date.isoformat() if version_date else None,
        "trim": trim,
    }

    begin, end = validate_dates(begin=begin, end=end)

    # grab extents if begin is before CWMS DB were implemented to prevent empty queries outside of extents
    if begin < datetime(2014, 1, 1, tzinfo=timezone.utc) and multithread:
        begin_extent, _, _ = get_ts_extents(ts_id=ts_id, office_id=office_id)
        # replace begin with begin extent if outside extents
        if begin < begin_extent:
            begin = begin_extent
            logger.debug(
                f"Requested begin was before any data in this timeseries. Reseting to {begin}"
            )

    chunk_size = (
        timedelta(days=max_days_per_chunk)
        if max_days_per_chunk is not None
        else get_timeseries_chunk_size(ts_id)
    )
    chunks = chunk_timeseries_time_range(begin, end, chunk_size)

    # find max worker thread
    max_workers = max(min(len(chunks), max_workers), 1)

    # if not multithread
    if max_workers == 1 or not multithread:
        response = api.get_with_paging(
            selector=selector, endpoint="timeseries", params=params
        )
        return Data(response, selector=selector)
    else:
        logger.debug(
            f"Fetching {len(chunks)} chunks of timeseries data with {max_workers} threads"
        )
        # fetch the data
        chunk_params = params.copy()
        chunk_params["trim"] = False
        result_list = fetch_timeseries_chunks(
            chunks,
            chunk_params,
            selector,
            endpoint,
            max_workers,
        )

        # combine the results
        results = combine_timeseries_results(result_list, trim=trim is not False)

        return results


def timeseries_df_to_json(
    data: pd.DataFrame,
    ts_id: str,
    units: str,
    office_id: str,
    version_date: Optional[datetime] = None,
) -> JSON:
    """This function converts a dataframe to a json dictionary in the correct format to be posted using the store_timeseries function.

    Parameters
    ----------
        data: pd.Dataframe
            Time Series data to be stored.  Data must be provided in the following format
                dataframe should have three columns date-time, value, quality-code. date-time values
                can be a string in ISO8601 format or a datetime field. if quality-code column is not
                present is will be set to 0.
                                        date-time value  quality-code
                0   2023-12-20T14:45:00.000-05:00  93.1           0
                1   2023-12-20T15:00:00.000-05:00  99.8           0
                2   2023-12-20T15:15:00.000-05:00  98.5           0
                3   2023-12-20T15:30:00.000-05:00  98.5           0
        ts_id: str
            timeseries id:specified name of the timeseries to be posted to
        office_id: str
            the owning office of the time series
        units: str
            units of values to be stored (ie. ft, in, m, cfs....)
        version_date: datetime, optional, default is None
            Version date of time series values to be posted. A datetime without a timezone is treated as UTC.

    Returns:
        JSON.  Dates in JSON will be in UTC to be stored in
    """

    # make a copy so original dataframe does not get updated.
    df = data.copy()
    # check dataframe columns
    if "quality-code" not in df:
        df["quality-code"] = 0
    if "date-time" not in df:
        raise TypeError(
            "date-time is a required column in data when posting as a dataframe"
        )
    if "value" not in df:
        raise TypeError(
            "value is a required column when posting data when posting as a dataframe"
        )

    # make sure that date-time column is in ISO8601 format and keep CWMS
    # millisecond precision to match the API and pandas 2/3 behavior.
    df["date-time"] = pd.to_datetime(df["date-time"], utc=True).dt.as_unit("ms")
    df["date-time"] = df["date-time"].apply(pd.Timestamp.isoformat)
    df = df.reindex(columns=["date-time", "value", "quality-code"])

    # Replace NaN/NA/NaT in value column with None so they serialize as JSON
    # null rather than the invalid JSON literal NaN.
    df["value"] = df["value"].astype(object).where(df["value"].notna(), other=None)

    if version_date:
        if version_date.tzinfo is None:
            # CDA needs an offset on the version date. Treat a naive value as
            # UTC, the same way the date-time column is handled above.
            version_date = version_date.replace(tzinfo=timezone.utc)
        version_date_iso = version_date.isoformat()
    else:
        version_date_iso = None
    ts_dict = {
        "name": ts_id,
        "office-id": office_id,
        "units": units,
        "values": df.values.tolist(),
        "version-date": version_date_iso,
    }

    return ts_dict


def store_multi_timeseries_df(
    data: pd.DataFrame,
    office_id: str,
    create_as_ltrs: Optional[bool] = False,
    store_rule: Optional[str] = None,
    override_protection: Optional[bool] = False,
    multithread: Optional[bool] = True,
    max_workers: Optional[int] = 30,
) -> None:
    """stored mulitple timeseries from a dataframe.  The dataframe must be a metled dataframe with columns
    for date-time, value, quality-code(optional), ts_id, units, and version_date(optional).  The dataframe will
    be grouped by ts_id and version_date and each group will be posted as a separate timeseries using the store_timeseries
    function.  If version_date column is not included then all data will be stored as unversioned data.  If version_date
    column is included then data will be grouped by ts_id and version_date and stored as versioned timeseries with the
    version date specified in the version_date column.

    Parameters
    ----------
        data: dataframe
            Time Series data to be stored.  Dataframe must be melted with columns for date-time, value, quality-code(optional),
            ts_id, units, and version_date(optional).
                                        date-time value  quality-code  ts_id                                  units   version_date
                0   2023-12-20T14:45:00.000-05:00  93.1           0   OMA.Stage.Inst.6Hours.0.Fcst-MRBWM-GRFT ft     2024-04-22 07:00:00-05:00
                1   2023-12-20T15:00:00.000-05:00  99.8           0   OMA.Stage.Inst.6Hours.0.Fcst-MRBWM-GRFT ft     2024-04-22 07:00:00-05:00
                2   2023-12-20T15:15:00.000-05:00  98.5           0   OMA.Stage.Inst.6Hours.0.Fcst-MRBWM-GRFT ft     2024-04-22 07:15:00-05:00
        office_id: string
            The owning office of the time series(s).
        create_as_ltrs: bool, optional, default is False
            Flag indicating if timeseries should be created as Local Regular Time Series.
        store_rule: str, optional, default is None:
            The business rule to use when merging the incoming with existing data. Available values :
                REPLACE_ALL,
                DO_NOT_REPLACE,
                REPLACE_MISSING_VALUES_ONLY,
                REPLACE_WITH_NON_MISSING,
                DELETE_INSERT.
        override_protection: bool, optional, default is False
            A flag to ignore the protected data quality flag when storing data.
        multithread: bool, default is true
            Specifies whether to store chunked time series values using multiple threads.
        max_workers: Int, Optional, default is None
            It is a number of Threads aka size of pool in concurrent.futures.ThreadPoolExecutor.

        Returns
        -------
            None

        Raises
        ------
        RuntimeError
            If any series fails to store. The message identifies failed series;
            other series may already have been stored successfully.
    """

    def store_ts_ids(
        data: pd.DataFrame,
        ts_id: str,
        office_id: str,
        version_date: Optional[datetime] = None,
    ) -> None:
        units = data["units"].iloc[0]
        data_json = timeseries_df_to_json(
            data=data,
            ts_id=ts_id,
            units=units,
            office_id=office_id,
            version_date=version_date,
        )
        store_timeseries(
            data=data_json,
            create_as_ltrs=create_as_ltrs,
            store_rule=store_rule,
            override_protection=override_protection,
            multithread=multithread,
        )
        return None

    required_columns = ["date-time", "value", "ts_id", "units"]
    for col in required_columns:
        if col not in data.columns:
            raise TypeError(
                f"{col} is a required column in data when posting multiple timeseries from a dataframe. Make sure you are using a melted dataframe with columns for date-time, value, quality-code(optional), ts_id, units, and version_date(optional)."
            )
    ts_data_all = data.copy()
    if "version_date" not in ts_data_all.columns:
        ts_data_all = ts_data_all.assign(version_date=pd.to_datetime(pd.Series([])))

    def version_key(value: Any) -> str:
        return "NaT" if pd.isna(value) else str(value)

    def get_ts_group(
        ts_id: str, version_date: str
    ) -> Tuple[Optional[datetime], pd.DataFrame]:
        if version_date == "NaT":
            return (
                None,
                ts_data_all[
                    (ts_data_all["ts_id"] == ts_id) & ts_data_all["version_date"].isna()
                ],
            )

        version_date_dt = pd.to_datetime(version_date)
        return (
            version_date_dt,
            ts_data_all[
                (ts_data_all["ts_id"] == ts_id)
                & (ts_data_all["version_date"] == version_date_dt)
            ],
        )

    unique_tsids = (
        ts_data_all["ts_id"].astype(str)
        + ":"
        + ts_data_all["version_date"].map(version_key)
    ).unique()

    errors: list[tuple[str, Exception]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {}
        for unique_tsid in unique_tsids:
            ts_id, version_date = unique_tsid.split(":", 1)
            version_date_dt, ts_data = get_ts_group(ts_id, version_date)
            if not ts_data.empty:
                future = executor.submit(
                    store_ts_ids, ts_data, ts_id, office_id, version_date_dt
                )
                futures[future] = unique_tsid

        for future in concurrent.futures.as_completed(futures):
            try:
                future.result()
            except Exception as e:
                errors.append((str(futures[future]), e))

    if errors:
        raise api.BatchError(
            f"{len(errors)} time series failed to store:", errors
        ) from errors[0][1]


def chunk_timeseries_data(
    data: Dict[str, Any], chunk_size: int
) -> List[Dict[str, Any]]:
    """
    Splits the time series values into smaller chunks.

    Parameters
    ----------
    values : list
        List of time series values to be stored.
    chunk_size : int
        Maximum number of values per chunk.

    Returns
    -------
    list
        List of chunks, where each chunk is a subset of the values.
    """
    values = data["values"]
    chunk_list = []
    for i in range(0, len(values), chunk_size):
        chunk = values[i : i + chunk_size]
        chunked_data = {
            "name": data["name"],
            "office-id": data["office-id"],
            "units": data["units"],
            "values": chunk,
            "version-date": data.get("version-date"),
        }

        chunk_list.append(chunked_data)
    return chunk_list


def store_timeseries(
    data: JSON,
    create_as_ltrs: Optional[bool] = False,
    store_rule: Optional[str] = None,
    override_protection: Optional[bool] = False,
    multithread: Optional[bool] = True,
    max_workers: int = 20,
    chunk_size: int = 2 * 7 * 24 * 4,  # two weeks of 15 min data
) -> None:
    """Will Create new TimeSeries if not already present.  Will store any data provided

    Parameters
    ----------
        data: JSON dictionary
            Time Series data to be stored.
        create_as_ltrs: bool, optional, default is False
            Flag indicating if timeseries should be created as Local Regular Time Series.
        store_rule: str, optional, default is None:
            The business rule to use when merging the incoming with existing data. Available values :
                REPLACE_ALL,
                DO_NOT_REPLACE,
                REPLACE_MISSING_VALUES_ONLY,
                REPLACE_WITH_NON_MISSING,
                DELETE_INSERT.
        override_protection: str, optional, default is False
            A flag to ignore the protected data quality when storing data.
        multithread: bool, default is true
        max_workers: int, default is 20, maximum numbers of worker threads,
            if saving more than 3 years of 15 minute data, consider using 30
        chunk_size: int, default is 2 * 7 * 24 * 4 (two weeks of 15 minute data),
            maximum values that will be saved by a thread, if saving more than 3 years of 15 minute data,
            consider using 30 days of 15 minute data

    Returns
    -------
    None
    """

    endpoint = "timeseries"
    params = {
        "create-as-lrts": create_as_ltrs,
        "store-rule": store_rule,
        "override-protection": override_protection,
    }

    if not isinstance(data, dict):
        raise ValueError("Cannot store a timeseries without a JSON data dictionary")

    # Chunk the data
    chunks = chunk_timeseries_data(data, chunk_size)

    # if multi-threaded not needed
    if len(chunks) == 1 or not multithread:
        return api.post(endpoint, data, params)

    if max_workers <= 0:
        raise ValueError("max_workers must be greater than 0")

    # A new series must exist before multiple transactions can write its data.
    # Complete one normal write first, then retain parallelism for the rest.
    _call_with_retry(api.post, endpoint, chunks[0], params)
    remaining_chunks = chunks[1:]
    actual_workers = min(max_workers, len(remaining_chunks))
    logger.debug(
        f"Storing {len(chunks)} chunks of timeseries data with {actual_workers} threads"
    )

    # Store chunks concurrently
    responses: List[Dict[str, Any]] = []
    errors: list[tuple[str, Exception]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=actual_workers) as executor:
        future_to_chunk = {
            executor.submit(_call_with_retry, api.post, endpoint, chunk, params): chunk
            for chunk in remaining_chunks
        }

        for future in concurrent.futures.as_completed(future_to_chunk):
            chunk = future_to_chunk[future]
            try:
                responses.append({"success": future.result()})
            except Exception as e:
                start_time = chunk["values"][0][0]
                end_time = chunk["values"][-1][0]
                error_msg = f"Error storing chunk from {start_time} to {end_time}: {e}"
                logger.debug(error_msg)
                errors.append(
                    (f"Error storing chunk from {start_time} to {end_time}", e)
                )
                responses.append({"error": error_msg})

    if errors:
        raise api.BatchError(
            f"{len(errors)} of {len(chunks)} chunk(s) failed to store:", errors
        ) from errors[0][1]

    return


def delete_timeseries(
    ts_id: str,
    office_id: str,
    begin: datetime,
    end: datetime,
    version_date: Optional[datetime] = None,
) -> None:
    """
    Deletes binary timeseries data with the given ID,
    office ID and time range.

    Parameters
    ----------
    timeseries_id : str
        The ID of the binary time series data to be deleted.
    office_id : str
        The ID of the office that the binary time series belongs to.
    begin : datetime
        The start date and time of the time range.
        If the datetime has a timezone it will be used,
        otherwise it is assumed to be in UTC.
    end : datetime
        The end date and time of the time range.
        If the datetime has a timezone it will be used,
        otherwise it is assumed to be in UTC.
    version_date : Optional[datetime]
        The time series date version to retrieve. If not supplied,
        the maximum date version for each time step in the retrieval
        window will be deleted.


    Returns
    -------
    None

    Raises
    ------
    ValueError
        If any of timeseries_id, office_id, begin, or end is None.
    ClientError
        If a 400 range error code response is returned from the server.
    NoDataFoundError
        If a 404 range error code response is returned from the server.
    ServerError
        If a 500 range error code response is returned from the server.
    """

    if ts_id is None:
        raise ValueError("Deleting binary timeseries requires an id")
    if office_id is None:
        raise ValueError("Deleting binary timeseries requires an office")
    if begin is None:
        raise ValueError("Deleting binary timeseries requires a time window")
    if end is None:
        raise ValueError("Deleting binary timeseries requires a time window")

    endpoint = f"timeseries/{ts_id}"
    version_date_str = version_date.isoformat() if version_date else None
    params = {
        "office": office_id,
        "begin": begin.isoformat(),
        "end": end.isoformat(),
        "version-date": version_date_str,
    }

    return api.delete(endpoint, params=params)
