"""Functions that implement logic independent of the environment: Dash (interactive) or command-line (batch)."""


import base64
import io
import logging
import shutil

from pathlib import Path
from functools import wraps
from collections.abc import Callable
from dataclasses import asdict, dataclass, field, fields
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from pandas.core.groupby.generic import SeriesGroupBy  # Just for type hinting

from . import config as cfg


@dataclass(slots=True)
class Frames:
    data: pd.DataFrame = field(default_factory=pd.DataFrame)
    meta: pd.DataFrame = field(default_factory=pd.DataFrame)
    station: pd.DataFrame = field(default_factory=pd.DataFrame)
    notes: pd.DataFrame = field(default_factory=pd.DataFrame)

@dataclass(slots=True)
class WorksheetNames:
    data: str
    meta: str
    station: str
    notes: str

class UnmatchedColumnsError(ValueError):
    pass

class UnsupportedFileTypeError(ValueError):
    pass

class BadFileError(ValueError):
    pass

class DuplicateTimestampError(ValueError):
    pass

class SiteIdNotFoundError(ValueError):
    pass

class StandardColumnNotFoundError(ValueError):
    pass

class TimestampColumnNotFoundError(StandardColumnNotFoundError):
    pass

ee_logger: logging.Logger = logging.getLogger(f'{cfg.program_name}_ee.{__name__}')

def log_func[**P, R](fn: Callable[P, R]) -> Callable[P, R]:
    @wraps(fn)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        """Function entry and exit logger, capturing exceptions as well.

        Very simplistic wrapper; no argument logging or execution timing.

        Parameters:
            fn      The function to be wrapped
            args    Positional arguments to be passed into the function
            kwargs  Keyword argments to be passed into the function

        Returns:
            The wrapped function's result
        """
        ee_logger.debug('>>> Enter.', extra={'fname': fn.__name__})

        try:
            out: R = fn(*args, **kwargs)
        except Exception as ex:
            ee_logger.debug('<<< Exception: %s', ex, exc_info=True, extra={'fname': fn.__name__})
            raise

        ee_logger.debug('<<< Exit.', extra={'fname': fn.__name__})
        return out
    return wrapper

# Configuration-derived variables for brevity
file_cache: Path = Path(cfg.config.application.file_cache_root)

csv_extensions: list[str] = cfg.config.input.datalogger_file_extensions
excel_extensions: list[str] = cfg.config.input.excel_file_extensions
extra_na_values: list[str] = cfg.config.input.extra_na_values

worksheet_names: WorksheetNames = WorksheetNames(**cfg.config.output.worksheet_names)
data_na_repr: str = cfg.config.output.data_na_representation
hyperlink_column: str = cfg.config.output.notes_hyperlink_column
qa_report_columns: list[str] = cfg.config.output.notes_columns

timestamp_column: str = cfg.config.metadata.timestamp_column
seqno_column: str = cfg.config.metadata.sequence_number_column
default_sampling_interval: pd.Timedelta = pd.Timedelta(cfg.config.metadata.default_sampling_interval,
                                                       unit='seconds')   # To be overridden by site metadata
meta_columns: list[str] = cfg.config.metadata.input_variable_meta_columns
station_columns: list[str] = cfg.config.metadata.input_site_meta_columns
input_site_id_columns: list[str] = cfg.config.metadata.input_site_id_column
meta_site_id_column: str = cfg.config.metadata.meta_site_id_column
units_column: str = cfg.config.metadata.input_units_column
description_column: str = cfg.config.metadata.input_description_column
column_name_column: str = cfg.config.metadata.input_column_name_column
field_column: str = cfg.config.metadata.meta_field_column
aliases_column: str = cfg.config.metadata.meta_aliases_column
interval_column: str = cfg.config.metadata.meta_interval_column
site_key_column: str = cfg.config.metadata.meta_site_key_column
df_meta_sites: pd.DataFrame = cfg.metadata['sites']
df_meta_columns: pd.DataFrame = cfg.metadata['columns']

# Child logger inherits root logger settings
logger: logging.Logger = logging.getLogger(f'{cfg.program_name}.{__name__}')
pd.set_option('plotting.backend', 'plotly')


@log_func
def load_data(filename: str, contents: str | None = None) -> Frames:
    """Load a data file (CSV with .dat or .csv suffix; or Excel) and return three DataFrames: data, metadata, and station data.

    Files from data loggers have additional information in the first few lines, including column names and descriptions and
    station information. Turn these into separate DataFrames for metadata and station data, respectively; skip them when loading
    the main data DataFrame.

    Excel files are expected to have been saved by this same app, in which case they have four worksheets, named
    Data, Columns, station, and Notes. Or, if saved by an earlier version, only three because there would be no Notes.

    There are two distinct cases:
    1. The file was uploaded and persisted on the server. filename contains the (absolute or relative) path,
       contents is ignored, and the file is read from disk.
    2. The file was loaded into the browser by dcc.Upload and kept in memory as a base64-encoded string. filename contains the
       original filename without the path, used only to get the suffix.

    Limitations:
        File type derived from filename suffix, not contents; this is fragile. In case the contents are not as expected,
            the error message is likely to be cryptic.
        No recovery in the case of an Excel file if meta- or station data are missing but valid data is there.
        No recovery if the case of a CSV file if the top rows are not as expected.
            (In both cases, the result is a file reading exception.)

    Parameters:
        filename    The name or path of the file
        contents    Base64-encoded string of the file contents

    Returns:
        Four or three DataFrames: data, metadata, station data, and (Excel case, unless from an early version) QA notes
    
    Raises:
        UnsupportedFileTypeError     The file suffix is not .dat, .csv, .xls, or .xlsx
        BadFileError                 The file could not be read or parsed, or was missing expected worksheets
    """

    if contents is not None:        # dcc.Upload loaded a single file to append the current file to
        logger.debug('Uploaded contents: %s', contents[:80])

        content_string: str
        _, content_string = contents.split(',')  # File contents are preceded by a file type string

        b64decoded: bytes = base64.b64decode(content_string)
        logger.debug('Got decoded file contents.')

    frames: Frames = Frames()
    file_path: Path = Path(filename)
    try:
        match file_path.suffix.lower():
            case ext if ext in csv_extensions:
                # Assume that the user uploaded a raw-data CSV file
                logger.info('Reading CSV data file. Expect additional info in the first four rows.')
                if contents is None:
                    with open(filename, encoding='utf-8') as file:
                        buffer: io.StringIO = io.StringIO(file.read())
                else:
                    buffer: io.StringIO = io.StringIO(b64decoded.decode('utf-8'))

                # First pass to read the real data
                frames.data = pd.read_csv(buffer, skiprows=[0, 2, 3], parse_dates=[0], na_values=extra_na_values)

                # Second pass to read the column metadata
                buffer.seek(0)
                frames.meta = pd.read_csv(buffer, header=None, skiprows=[0], nrows=3).T
                frames.meta.columns = meta_columns

                # Third pass to read the station data
                # NOTE: Limit the columns to avoid problems in case the raw-data file was edited in Excel
                buffer.seek(0)
                frames.station = pd.read_csv(buffer, header=None, nrows=1, names=station_columns, usecols=station_columns)
            case ext if ext in excel_extensions:
                # Assume that the user uploaded an Excel file
                logger.info('Reading Excel workbook. Expect three or four worksheets.')
                if contents is None:
                    with open(filename, 'rb') as file:
                        buffer = io.BytesIO(file.read())
                else:
                    buffer = io.BytesIO(b64decoded)

                # Prefer configured worksheet names, allowing the legacy station worksheet name.
                with pd.ExcelFile(buffer) as xl:
                    sheet_names: list[str] = xl.sheet_names
                    logger.debug('Excel worksheets found: %s', sheet_names)

                    station_sheet_name = worksheet_names.station
                    if station_sheet_name not in sheet_names and 'Site' in sheet_names:
                        station_sheet_name = 'Site'

                    if (len(sheet_names) < 3 or
                        len(set(sheet_names).intersection((
                            worksheet_names.data,
                            worksheet_names.meta,
                            station_sheet_name,
                        ))) < 3
                    ):
                        logger.error('Expected at least three worksheets named %s.',
                                     ', '.join(list(asdict(worksheet_names).values())[:3]))
                        raise BadFileError(
                            f'Expected at least three worksheets named {worksheet_names.data}, ' +
                            f'{worksheet_names.meta}, and {worksheet_names.station}. Found: {", ".join(sheet_names)}.'
                        )

                    frames.data = pd.read_excel(xl, sheet_name=worksheet_names.data)

                    # The aliases column in column metadata contains strings which are comma-separated lists. An empty list is represented by
                    # an empty string, which is saved to EXcel as such. But upon reading, by default pandas converts empty strings to NaN,
                    # which is not a problem in most columns but creates inconsistency in the Aliases column.
                    frames.meta = pd.read_excel(xl, sheet_name=worksheet_names.meta, dtype=str).fillna({aliases_column: ''})
                    # frames.meta.columns = meta_columns
                    frames.station = pd.read_excel(xl, sheet_name=station_sheet_name)
                    # frames.station.columns = station_columns

                    if worksheet_names.notes in sheet_names:
                        frames.notes = pd.read_excel(xl, sheet_name=worksheet_names.notes)
                        logger.info(
                            'Notes worksheet found. Unless in Append mode, will copy worksheet unaltered upon save.'
                        )

                        # Reconstitute any Links column upon write. This avoids having to keep track of whether the input file
                        # is a .dat or .xlsx, whether notes were newly generated or appended, etc.
                        if hyperlink_column in frames.notes.columns:
                            frames.notes = frames.notes.drop(columns=hyperlink_column)
                    else:
                        logger.info(
                            'No Notes worksheet in this file. Will perform QA and write new worksheet upon save.'
                        )
            case _:
                # This should not happen: the Upload element limits the supported filename extensions.
                logger.error(f'Unsupported file type: {Path(filename).suffix}.')
                raise UnsupportedFileTypeError(f'We do not support the **{Path(filename).suffix}** file type.')
    except (UnsupportedFileTypeError, BadFileError):
        raise
    except (UnicodeDecodeError, ValueError) as err:
        logger.error('Error reading file %s. %s', filename, err)
        raise BadFileError(str(err)) from err

    if contents is None and file_path.resolve().is_relative_to(file_cache.resolve()):
        file_path.unlink(missing_ok=True)  # Remove the file from the upload cache after reading it.

    logger.debug('DataFrames for %s, %s, and %s data populated.', worksheet_names.data, worksheet_names.meta, worksheet_names.station)
    return frames


def _find_input_site_id_column(df_site: pd.DataFrame) -> str:
    """Return the configured site ID column name present in the station data."""
    for column in input_site_id_columns:
        if column in df_site.columns:
            return column

    raise KeyError(
        f'None of the configured input site ID columns {input_site_id_columns} '
        f'were found in station data columns {list(df_site.columns)}.'
    )

@log_func
def clear_file_cache(upload_id: str = '') -> None:
    """Call after processing or clearing all files to empty the upload-file cache.

    The upload-file cache may have been cleared previously and not exist anymore, for example if the data was saved and is
    now being cleared, or saved again. In that case, this function is a no-op.

    Args:
        upload_id  If enabled, the file cache will have a subdirectory for each
                    individual instance of this app, to avoid conflict in multi-user
                    operation (each user gets their own instance).
                    Only clear the current instance's uploads.
    """
    target = file_cache / upload_id if upload_id else file_cache

    # If upload_id is enabled and the cache was already cleared, then the target directory is gone too, and it ends here.
    if not target.exists():
        logger.debug('Upload-file cache %s does not exist. Nothing to clear.', target)
        return

    if upload_id:
        logger.debug('Removing instance-specific upload directory %s.', target)
        shutil.rmtree(target, ignore_errors=True)
    else:
        # Keep the shared cache root; remove only its contents.
        logger.debug('Removing all uploaded files, if any, in %s.', target)
        for item in target.iterdir():
            if item.is_file() or item.is_symlink():
                item.unlink(missing_ok=True)
            elif item.is_dir():
                shutil.rmtree(item, ignore_errors=True)

def _common_prefix_length(name_a: str, name_b: str) -> int:
    """Return the length of the common prefix shared by two basename strings."""
    for i, (char_a, char_b) in enumerate(zip(name_a, name_b)):
        if char_a != char_b:
            return i
    return min(len(name_a), len(name_b))


@log_func
def pair_files_by_prefix(left_files: list[Path] | list[str], right_files: list[Path] | list[str]) -> list[tuple[str, str | None]]:
    """Pair files from two sets by matching the beginning of their base names.

    The function ignores differences in the trailing part of the names, which are often timestamps or other variable
    suffixes. A pair is returned only when each file has exactly one best match on the opposite side.

    Args:
        left_files    File paths or names from the first directory.
        right_files   File paths or names from the second directory.

    Returns:
        One tuple per left file: (left_path, right_path). If a left file has no unique bidirectional
        partner, right_path is None.
    """
    left_paths: list[Path] = [Path(p) for p in left_files]
    right_paths: list[Path] = [Path(p) for p in right_files]

    if not left_paths or not right_paths:
        return []

    # Extract and normalize basenames (remove extension, case-insensitive)
    # Path.stem is the idiomatic way to get the filename without suffix.
    left_lookup: dict[int, str] = {
        i: p.stem.casefold() for i, p in enumerate(left_paths)
    }
    right_lookup: dict[int, str] = {
        i: p.stem.casefold() for i, p in enumerate(right_paths)
    }

    def find_best_unique_match(name: str, candidates: dict[int, str]) -> int | None:
        """Find index of best (longest prefix) match if unique; return None if ambiguous or no match."""
        scores = {idx: _common_prefix_length(name, cand_name) for idx, cand_name in candidates.items()}
        scores = {idx: score for idx, score in scores.items() if score > 0}
        if not scores:
            return None
        
        max_score = max(scores.values())
        best_matches = [idx for idx, score in scores.items() if score == max_score]
        return best_matches[0] if len(best_matches) == 1 else None

    matches: list[tuple[str, str | None]] = []
    for left_idx, left_name in left_lookup.items():
        # Find best match on right side
        right_idx = find_best_unique_match(left_name, right_lookup)
        
        if right_idx is None:
            logger.debug('No unique match for "%s".', left_paths[left_idx])
            matches.append((str(left_paths[left_idx]), None))
            continue

        # Verify it's bidirectional (right also best-matches this left)
        if find_best_unique_match(right_lookup[right_idx], left_lookup) == left_idx:
            matches.append((str(left_paths[left_idx]), str(right_paths[right_idx])))
        else:
            logger.debug('Match "%s" for "%s" is not bidirectional.', right_lookup[right_idx], left_paths[left_idx])
            matches.append((str(left_paths[left_idx]), None))

    return matches


@log_func
def merge_metadata(frames: Frames) -> None:
    """Merge the limited metadata from the .DAT file with the static metadata read at startup; standardize field names.

    This also provides an opportunity for a few simple consistency checks. Any errors should not be
    treated as fatal: we can still ingest the data but metadata in the output will be limited.

    If the input is an Excel file, it may already have merged metadata. We can tell by counting columns:
    .DAT column metadata has only three, site metadata has seven, while any merge product has many more. 
    In the latter case, discard all the extra columns and perform the merge all over again.
    In that way, any output file will get the latest version of the metadata and column names.

    Args:
        frames      The four DataFrames (data, meta, station, notes) for one file

    Raises:
        SiteIdNotFoundError: The site ID in the station DataFrame was not found in the site or column metadata.
                             Output metadata will be limited to what the .DAT file provides.
    """

    # Basic operation:
    # 1. Join the site metadata from the input file with the static site metadata, using the site ID as join key.
    #    - Normalize the site IDs (lowercase, "_" instead of space) before joining.
    #    - The two site ID columns should have different names; keep both.
    #    - There may be multiple matching records in the static site metadata, with a different Start Date. This
    #      can happen if a site is modified or relocated. Take all matching records (note that they will all share
    #      the same Site ID).
    #    - In the output, maintain the Site ID values (original, not normalized) from both the .DAT file and the
    #      static metadata; they may differ before normalization, which may be useful to show.
    # 2. Using the site key (not to be confused with the site ID) from the merged site metadata, extract the
    #    associated column metadata from the static column metadata.
    #    - In case of multiple matching site records, they must all have the same site key; only one set of column
    #      metadata applies. Deduplication of the join result may be required.
    # 3. If the input is from an Excel file, drop the columns, if any, that came from the static metadata at the
    #    time the file was saved, and perform the merge again. Do this for both site and column metadata.
    #    - This allows for convenient migration of existing files to the latest metadata.
    # 4. If the Site ID is not found in the static metadata or there is no associated column metadata, raise
    #    an exception. This is not fatal, but will be logged and reported to the user. The output file will
    #    simply have limited metadata, which is also the case if static column metadata is incomplete.

    df_site: pd.DataFrame = frames.station

    # If there are more site columns than what's in a .DAT file, the input must be an Excel file that
    # already has merged metadata. If so, drop the extra columns (and, potentially, any additional rows)
    # and perform the merge again.
    # Ignore KeyErrors when dropping columns: df_meta_sites has additional columns (SiteKey, normalized_site_id) 
    # which are not preserved in the saved Excel file.
    # NOTE: This assumes that site metadata records don't change; instead, any edits are applied
    #       by creating a new row, with a different Start Date.
    if len(df_site.columns) > len(station_columns):
        df_site.drop(columns=df_meta_sites.columns, index=df_site.index[1:], inplace=True, errors='ignore')

    site_id_column = _find_input_site_id_column(df_site)
    site_id_dat: str = df_site.at[0, site_id_column]
    df_site['normalized_site_id'] = df_site[site_id_column].apply(cfg.normalize_name)
    df_site = df_site.merge(df_meta_sites, on='normalized_site_id', how='left')
    
    if pd.isna(df_site.at[0, meta_site_id_column]):
        logger.warning('Site ID "%s" not found in static site metadata. Output will only have metadata from the input file.', site_id_dat)
        raise SiteIdNotFoundError(f'Site ID {site_id_dat} not found in static site metadata.')
    
    site_key: str = df_site.at[0, site_key_column]

    # In addition to getting rid of columns that are for internal use only, also try to convert the sampling interval
    # to integer. If the static metadata is cleaned up, this may not be necessary, but initially there was one site with a
    # non-numeric value in this column, which causes the in-memory copy to keep the entire column as dtype str. Once we pick out
    # the row for the current site, chances are we can use the integer value.
    frames.station = df_site.drop(columns=['normalized_site_id', site_key_column]).astype({interval_column: 'int'}, errors='ignore')

    logger.info('Site ID "%s" found in static site metadata. Site metadata merged.', site_id_dat)

    column_metadata: pd.DataFrame = df_meta_columns[df_meta_columns[site_key_column] == site_key]
    if column_metadata.empty:
        logger.warning('No static column metadata found for site ID "%s" with site key "%s". Output will have limited column metadata.', site_id_dat, site_key)
        raise SiteIdNotFoundError(f'No column metadata found for site key "{site_key}".')
    
    # If the input file is a .DAT file, drop the second ("Units") column: the Units column from the static metadata supersedes it.
    # If it's an Excel file, drop all columns that came from the static metadata at the time the file was saved.
    # NOTE: Static metadata already includes a column called Units, but include the input "Units" column name just in case the names get out of sync.
    df_columns: pd.DataFrame = frames.meta.drop(columns=[meta_columns[1]] + list(column_metadata.columns), errors='ignore')
    df_columns = df_columns.merge(column_metadata, left_on=meta_columns[0], right_on='merge_key', how='left')

    # Replace the Name from the input file with the standardized Field name from the static metadata, wherever available.
    df_columns[column_name_column] = df_columns[column_name_column].where(df_columns[field_column].isna(), df_columns[field_column])

    # Remove the Field name from the Aliases, because it is redundant. Turn the list back into a comma-separated string.
    # But first replace NaNs with empty lists.
    isna = df_columns[aliases_column].isna()
    df_columns.loc[isna, aliases_column] = pd.Series([[]] * isna.sum()).values
    df_columns[aliases_column] = df_columns.apply(lambda row: ','.join([x for x in row[aliases_column] if x != row[field_column]]), axis='columns')

    logger.info('Column metadata merged for site ID %s.', site_id_dat)
    if num_missing_columns := df_columns[field_column].isna().sum():
        logger.warning('Incomplete metadata: No static column metadata found for %s of %s column%s.',
                       num_missing_columns, len(df_columns), "s" if num_missing_columns > 1 else "")
    
    # Rename data columns to standard names. Use a lookup rather than relying on order. In contrast to a .DAT file,
    # if the input is an Excel file someone could have messed with the data column order.
    frames.data.columns = frames.data.columns.to_series().replace(df_columns.set_index('merge_key')[field_column])
    frames.meta = df_columns.drop(columns=['merge_key', field_column, site_key_column])
    return

def find_standard_column_match(frames: list[pd.DataFrame], standard_column: str, dtype: str) -> dict[str, str]:
    """Identify the timestamp or sequence number column in the input data.

    Args:
        frames              The four DataFrames (data, meta, station, notes) for one file
        standard_column     The currently configured name of the standard column (e.g., "Timestamp" or "SeqNum")
        dtype               The expected column data type of the standard column (usually "datetime" or "int")
    
    Returns:
        A mapping from original column name to standard name; a single item.

    Raises:
        StandardColumnNotFoundError     No column has the right data type, or multiple columns do and the names
                                        do not help pick the right one.
    """

    candidates: pd.Index = frames.data.select_dtypes(dtype).columns
    match len(candidates):
        case 0:
            message: str = f'No column of the right data type for "{standard_column}" found.'
            logger.warning(message)
            raise StandardColumnNotFoundError(message)
        case 1:
            renamer: dict[str, str] = {candidates[0]: standard_column}
        case _:
            # More than one column with the right dtype. Try using the column name to pick the right one.
            # Look in column metadata aliases for a name match. Use case and separator normalization.
            # NOTE that, apart from normalization, it must be an identical match: partial matches could lead to a lot
            #      of ambiguity. For example, if there were an additional column called "OldTimestamp" or something like that.
            aliases = (df_meta_columns
                        .loc[df_meta_columns[field_column] == standard_column, 'merge_key']
                        .drop_duplicates()               # Lots of duplicates among the aliases
                        .apply(cfg.normalize_name)
                        .drop_duplicates()               # Still more duplicates after normalization
                        )

            matches = [k for k, v in 
                        {c: next(iter(aliases[aliases == cfg.normalize_name(c)]), None) for c in candidates}.items()
                        if v is not None]
            if len(matches) == 1:
                renamer: dict[str, str] = {matches[0]: standard_column}
            else:
                message: str = f'Multiple columns of the right data type for {standard_column} found.'
                logger.warning(message)
                raise StandardColumnNotFoundError(message)

    return renamer

@log_func
def _verify_standard_columns(frames: Frames) -> None:
    """Make sure that the configured timestamp and sequence number columns are actually in the data and column metadata.
    
    If not, it means that no metadata was found for the site or the columns. Use a heuristic approach to identify these
    two columns and, if found, rename them to the configured names (in both data and column metadata).

    Args:
        frames      The four DataFrames (data, meta, station, notes) for one file

    Raises:
        TimestampColumnNotFound     No column could be unambiguously identified as the timestamp column. Do not save this file.
    """

    names: pd.Series = frames.meta[meta_columns[0]]
    renamer: dict[str, str] = {}

    # Timestamp column: probably the only column containing timestamps. If multiple such columns, look among all known
    # aliases for the timestamp column for a match.
    if timestamp_column not in names.values:
        try:
            renamer.update(find_standard_column_match(frames, timestamp_column, 'datetime'))
            logger.info('Timestamp column found and renamed to "%s".', timestamp_column)
        except StandardColumnNotFoundError as err:
            raise TimestampColumnNotFoundError(str(err) + ' Do not save.')

    # Sequence number column: Possibly the only integer column. If multiple (in case a sensor produced nothing but whole numbers),
    # look among all known aliases for a match. If that doesn't work, let it go. This column is not essential,
    # and the worst that will happen is that a new sequence number column is generated with the old one still present.
    if seqno_column not in names.values:
        try:
            renamer.update(find_standard_column_match(frames, seqno_column, 'int'))
            logger.info('Sequence number column found and renamed to "%s".', seqno_column)
        except StandardColumnNotFoundError:
            pass
    
    # These are no-ops if no renamer was ever constructed.
    frames.meta[meta_columns[0]] = names.replace(renamer)
    frames.data = frames.data.rename(columns=renamer)


@log_func
def prepare_for_append(frames: Frames) -> SiteIdNotFoundError | None:
    """Apply metadata and standardize data columns before appending a file.

    Site metadata is optional for appending, but standard timestamp and sequence columns
    must be identified before append() compares and concatenates the data.

    Returns the site-metadata error, if any, so callers can report incomplete metadata
    while still proceeding when standard columns can be identified.
    """
    metadata_error: SiteIdNotFoundError | None = None
    try:
        merge_metadata(frames)
    except SiteIdNotFoundError as err:
        logger.info('Continuing with incomplete metadata: %s', err)
        metadata_error = err

    _verify_standard_columns(frames)
    return metadata_error


@log_func
def _get_sampling_interval(df_site: pd.DataFrame) -> pd.Timedelta:
    """Determine the sampling interval for the site, from the static metadata or the configuration default.

    Look up the sampling interval in the metadata. This must be an integer (interpreted as the number of
    minutes) or a string that can be converted to a valid pandas Timedelta object. If invalid or missing,
    use the default value from the configuration settings.

    Args:
        df_site     The combined site metadata (from .DAT file and static metadata)

    Returns:
        The sampling interval
    """

    # Find the sampling interval in the site metadata. If it's not there, use the default value from the
    # configuration settings.
    has_interval_value: bool
    try:
        interval_value = df_site.at[0, interval_column]
        has_interval_value = pd.notna(interval_value)
    except KeyError:        # Metadata does not have the interval column (because no matching static metadata was found)
        has_interval_value = False

    site_id: str = df_site.at[0, _find_input_site_id_column(df_site)]  # For logging purposes

    sampling_interval: pd.Timedelta | None
    if has_interval_value:      # Try interpreting as integer minutes first
        try:
            sampling_interval = pd.Timedelta(f'{int(interval_value)}min')
        except ValueError:
            sampling_interval = None

    if has_interval_value and sampling_interval is None:    # Try interpreting as a Timedelta string
        try:
            sampling_interval = pd.Timedelta(interval_value)
        except ValueError:
            logger.warning('Invalid sampling interval %s for site "%s" in metadata.', interval_value, site_id)
            sampling_interval = None
    
    if not has_interval_value or sampling_interval is None:
        logger.info('No valid sampling interval found for site "%s" in metadata. Using default value from configuration settings.', site_id)
        sampling_interval = pd.Timedelta(default_sampling_interval)

    return sampling_interval


@log_func
def multi_df_to_excel(frames: Frames, filename: str, upload_id: str) -> str:
    """Save the DataFrames to an Excel file in the upload-scoped download cache.

    Each of the DataFrames becomes a separate worksheet in the file, named Data, Columns, and station.

    Parameters:
        frames      The four DataFrames (data, meta, station, notes) for one file
        filename    The filename presented to the browser and used in the download cache
        upload_id   The UUID assigned by dash_uploader_uppy5 to this upload session

    Returns:
        The URL of the Flask download endpoint for the saved file
    """

    # The worksheet names in the Excel file are not necessarily the same as the DataFrame attribute names in frames.
    # So match each sheet name to the right frame. And keep them in the same order.
    sheets = {getattr(worksheet_names, field.name): getattr(frames, field.name) for field in fields(frames)}

    download_root: Path = file_cache / upload_id / 'download'
    download_root.mkdir(parents=True, exist_ok=True)
    storage_name: str = Path(filename).name
    storage_path: Path = download_root / storage_name

    # Writing multiple worksheets is a little tricky and requires an ExcelWriter context manager.
    # Setting column widths is even trickier.
    with pd.ExcelWriter(storage_path) as xl:
        for sheet, df in sheets.items():
            logger.debug('Writing %s to sheet %s.', type(df).__name__, sheet)

            # Worksheet "Notes": Add hyperlinks to the start timestamp in the "Data" worksheet.
            if (sheet == worksheet_names.notes):
                df.insert(
                    0,
                    hyperlink_column,
                    [
                        f'=HYPERLINK("#"&CELL("address",INDEX({worksheet_names.data}!$A:$A,MATCH($B{row},{worksheet_names.data}!$A:$A,0))),"   🔗")'
                        for row in range(2, len(df) + 2)
                    ],
                )

            df.to_excel(
                xl,
                index=False,
                sheet_name=sheet,
                na_rep=data_na_repr if sheet == worksheet_names.data else '',
            )

            for column_index, column in enumerate(df.columns):
                header_width: int = len(str(column))
                if sheet == worksheet_names.data:
                    if column == timestamp_column:
                        value_width = len('yyyy-mm-dd HH:MM:SS')
                    elif column == seqno_column:
                        value_width = len(str(len(df[column])))
                    else:
                        value_width = len('0.0000')
                    column_width = max(header_width, value_width)
                else:
                    # The Link column contains only short hyperlink characters.
                    if column == hyperlink_column:
                        column_width = header_width
                    else:
                        value_width = df[column].astype(str).str.len().max()
                        column_width = max(header_width, value_width)

                xl.sheets[sheet].set_column(column_index, column_index, column_width)

    logger.debug('Excel file written to %s.', storage_path)
    return f'/download/{quote(Path(upload_id).name, safe="")}/{quote(storage_name, safe="")}'


@log_func
def render_graphs(
    df_data: pd.DataFrame, df_meta: pd.DataFrame, showcols: list[str], single_plot: bool = False
) -> go.Figure:
    """For each of the selected columns, generate a trace in a Plotly graph.

    The graphs are either stacked vertically and rendered from the top down in the order in which the columns
    appear in the list, or combined into a single multivariable plot.

    Parameters:
        df_data        The multicolumn time sequence of sensor data
        df_meta        The column metadata, used to get the column descriptions and units for labeling the graphs
        showcols       Names of the selected columns
        single_plot    If true, create a single multivariable plot; otherwise, multiple single-variable plots

    Returns:
        A Plotly Figure containing all graphs
    """

    df_show: pd.DataFrame = df_data.set_index(timestamp_column)[showcols]

    def make_trace(col: str) -> go.Scatter:
        return go.Scatter(x=df_show.index, y=df_show[col], mode='lines', name=col, hovertemplate='%{y:.4g}')
    
    df_cols: pd.DataFrame = df_meta.set_index(column_name_column)

    # If no static metadata was found, the units column will come from the input, but there will be no
    # description column. In that case, add the description column and populate it with the column names.
    if description_column not in df_cols.columns:
        df_cols[description_column] = pd.Series(df_cols.index, index=df_cols.index)

    df_cols = df_cols.loc[df_cols.index.intersection(showcols), [units_column, description_column]]
    
    # If static metadata is missing for some columns, those rows will be filled with NaNs.
    df_cols[units_column] = df_cols[units_column].fillna('')
    df_cols[description_column] = df_cols[description_column].fillna(df_cols.index.to_series())

    if single_plot:
        logger.debug('Generating single-plot graph.')
        units = df_cols[units_column].iloc[0] if df_cols[units_column].nunique(dropna=False) == 1 else ''
        if not units:
            logger.info('Multiple units found among the selected columns. Units will not be shown along the Y-axis.')

        fig = (go.Figure()
               .add_traces([make_trace(col) for col in showcols])
               .update_yaxes(title_text=units)
               .update_layout(legend_title_text='Variable', 
                              title=dict(text=', '.join(showcols), x=0.5, xanchor='center', yref='paper', yanchor='top'),
                              margin=dict(t=35),
                              hovermode='x unified',
                              height=720))      # TODO: Make configurable
    else:
        logger.debug('Generating stacked multi-plot graph.')
        nrows: int = len(showcols)

        # NOTE: make_subplots with shared_xaxes has a quirk that prevents the hover from working across all graphs unless you
        #       explicitly set the xaxis for each trace to the same name. See update_traces() below.
        #       This trick, however, hides the x-axis tick labels, requiring an override with update_xaxes() 
        #       to force them back on for at least one of the axes (currently, they only show for the top subplot).
        fig = (make_subplots(rows=nrows, cols=1, 
                             shared_xaxes=True, 
                             vertical_spacing=0.17/nrows, row_heights=[1/nrows]*nrows, 
                             subplot_titles=[df_cols[description_column].get(col, col) for col in showcols])
               .add_traces([make_trace(col) for col in showcols], rows=[i+1 for i in range(len(showcols))], cols=1)
               .update_traces(xaxis='x')
               .update_xaxes(showticklabels=True)
               .update_layout(legend_title_text='Variable', 
                              margin=dict(t=25), 
                              hoversubplots='axis',
                              hovermode='x unified',
                              height=80 + 220 * nrows)
        )

        for i, col in enumerate(showcols):
            units = df_cols[units_column].get(col, '')
            units = '' if pd.isna(units) else units
            fig.update_yaxes(title_text=units, row=i+1)

    logger.debug('Plot generated.')
    return fig


@log_func
def _report_duplicates(df: pd.DataFrame, sampling_interval: pd.Timedelta) -> pd.DataFrame:
    """Construct a report listing each occurrence of duplicated rows or duplicate timestamps with otherwise distinct values.

    There are three distinct cases:
        1. No duplicates: do nothing. Return an empty report. This is the normal, expected case.
        2. Duplicate samples (rows): all values in the duplicates are identical, so the extras can be dropped without
           loss. Remove the duplicates and record it in the report.
        3. Duplicate timestamps, but some or all of the variable values are distinct. As it is not clear what to do about
           this, raise an exception so the calling function can take action to prevent saving to Excel and report this
           in the UI. It will require manual intervention to deal with the problem.

    Assumptions:
        - The input DataFrame is sorted by timestamp, so any duplicates occur together, as repeated rows/timestamps.
        - Duplicate occurrences are somewhat rare. While it's easy enough to keep track of fully duplicated samples and
          where they occur (case 2), no attempt is made to report any further duplicates if any instance of case 3 is found.
        - Actual duplicate removal in the sensor data occurs elsewhere.

    Parameters:
        df                  Input DataFrame
        sampling_interval   The sampling interval for the current site/file

    Returns:
        A DataFrame (possibly empty) with the rows representing the report

    Raises:
        DuplicateTimestampError, if an instance of case 3 is found.
    """

    # Get just the rows with repeated timestamps. Usually empty.
    # In what follows, ignore the sequence number column. It is not a sensor data variable and we don't care about it.
    df_repeat: pd.DataFrame = df[df[timestamp_column].duplicated(keep=False)].drop(
        columns=seqno_column
    )

    # Just the locations in the time series, for reporting purposes. Usually empty.
    ts_repeat: pd.Series = df_repeat[timestamp_column].drop_duplicates()

    # If they are just repeated whole samples, nunique for each occurrence should be one. But if there are differences in the
    # variable values, then it'll be greater than one. Empty if no duplicates.
    nunique: pd.Series = (
        df_repeat.groupby(timestamp_column, as_index=True).nunique().max(axis='columns')
    )

    if (len(nunique) and max(nunique) > 1):
        logger.warning('Duplicate timestamps found. Do not save.')
        raise DuplicateTimestampError(
            f'Repeated timestamp found at {", ".join(ts_repeat.astype(str))}. Do not save to Excel.'
        )
    else:
        if len(ts_repeat):
            logger.info('Duplicate samples found.')
        grouper: pd.Series = (
            ts_repeat.diff()  # This compares each index label with its predecessor
            .bfill()  # The first one has no predecessor so becomes NaN; copy the first diff value (this actually works)
            .ne(sampling_interval)  # Only the ones after a gap become True/1
            .cumsum()  # This increments after each gap
        )
        grouped: SeriesGroupBy = ts_repeat.groupby(grouper)

        num_removed: int = len(df_repeat) - len(ts_repeat)
        return pd.DataFrame(
            dict(
                zip(
                    qa_report_columns,
                    [
                        grouped.first(),
                        grouped.last(),
                        'All',
                        'No',
                        f'Repeated samples; {num_removed} duplicate{"s" if num_removed > 1 else ""} removed.',
                    ],
                )
            ),
            columns=qa_report_columns,
        )


@log_func
def _report_missing_column_values(
    df: pd.DataFrame, column: str, qa_range: pd.Series | slice
) -> pd.DataFrame:
    """Construct a missing-value report for each occurrence or range of missing values in a given column.

    The report is intended to be included in the "Data Notes" worksheet of the output Excel file.

    In the input raw-data file, a dropout in an individual variable (column), presumably caused by a problem with a
    specific sensor, is represented by some placeholder, like the string "NAN", which in the DataFrame becomes a NaN.
    (Entire missing samples/rows due to a data logger problem are handled elsewhere.)

    The report is a DataFrame with zero or more rows and the following columns:
    - The first and last timestamps of the run of missing data (equal in the case of a singleton missing value);
    - The column name;
    - Whether or not it involves missing data (always "yes");
    - A description of the cause of the data problem (always "unknown", since we cannot guess from the data itself).

    Parameters:
        df                  Input DataFrame
        column              The column to be examined
        qa_range            If not slice(None), a boolean Series indicating the range of timestamps to be sanity-checked (in Append mode)

    Returns:
        A DataFrame (possibly empty) with the rows representing the report
    """

    nan_mask: pd.Series[bool]

    # In Append mode, limit the part of the time series analyzed.
    # But the mask that drives the analysis must have the same length as the DataFrame, initialized to False.
    if isinstance(qa_range, pd.Series):
        nan_mask = pd.Series(False, index=df.index)
        nan_mask[qa_range] = df.loc[qa_range, column].isna()
    else:
        nan_mask = df[column].isna()

    grouper: pd.Series = (
        nan_mask[nan_mask]  # Only keep the rows with NaNs
        .index.to_series()  # We only need the indices  # But we need them as a Series (otherwise diff() does not apply)
        .diff()  # This compares each index label with its predecessor
        .bfill()  # The first one has no predecessor so becomes NaN; copy the first diff value (this actually works)
        .ne(1)  # Only the ones after a gap become True/1
        .cumsum()  # This increments after each gap
    )
    grouped: SeriesGroupBy = df.loc[nan_mask, timestamp_column].groupby(grouper)
    report: pd.DataFrame = pd.DataFrame(
        dict(zip(qa_report_columns, [grouped.first(), grouped.last(), column, 'Yes', 'Unknown'])),
        columns=qa_report_columns,
    )

    if not report.empty:
        logger.info('Missing values found in column %s.', column)

    return report


@log_func
def _fill_missing_rows(df: pd.DataFrame, sampling_interval: pd.Timedelta) -> pd.DataFrame:
    """Complete a regular time series by inserting NaN-valued records wherever there are gaps.

    A dropout in the time series means that there simply is no record for the expected timestamp. There may be a single
    missing row/timestamp somewhere, or an entire missing period (sequence of timestamps). Either way, insert as
    many new rows as needed to fill the gap, with all column values (except the sequence-number column and, of course,
    the timestamp column) set to NaN. These will become NA-valued cells in the output Excel file.

    Renumber the sequence-number column, starting at zero. This eliminates any gaps or NaNs in this column.

    Assumptions:
        Input data represents a regular timeseries, with a constant, predictable time interval between samples, and the
        timestamps show no subtle drift or change. For example, if they fall generally on exactly 0, 15, 30, or 45
        minutes after the hour, they are never at 15-and-a-few-seconds, 30-minus-a-few-seconds, or some such variation.

    Parameters:
        df                  Input DataFrame
        sampling_interval   The sampling interval for the current site/file

    Returns:
        The input DataFrame, with zero or more new rows inserted
    """

    df_fixed: pd.DataFrame = (
        df.set_index(timestamp_column, drop=True)
        .drop(columns=seqno_column)  # Will reconstruct later
        .asfreq(freq=sampling_interval)
        .reset_index()  # Bring the timestamp back as a column
        .reset_index(names=seqno_column)
        .loc[:, df.columns]  # Restore the original column order
    )

    return df_fixed


@log_func
def _report_missing_samples(old_dt_index: pd.DatetimeIndex, new_dt_index: pd.DatetimeIndex,
                           sampling_interval:pd.Timedelta) -> pd.DataFrame:
    """Given the datetime index before and after insertion of missing rows, report what was found and changed.

    The report is intended to be included in the "Data Notes" worksheet of the output Excel file.

    In the input raw-data file, a missing sample/row, presumably caused by a problem with a data logger,
    causes a break in the regular sequence of timestamps. This sequence
    (Entire missing samples/rows due to a data logger problem are handled elsewhere.)

    The report is a DataFrame with zero or more rows and the following columns:
    - The first and last timestamps of the run of missing data (equal in the case of a singleton missing value);
    - The column name (always "all");
    - Whether or not it involves missing data (always "yes");
    - A description of the cause of the data problem (always "unknown", since we cannot guess from the data itself).

    Parameters:
        old_dt_index        The datetime index of the time series before restoration (with gaps)
        new_dt_index        The datetime index of the time series after restoration (gaps filled in)
        sampling_interval   The sampling interval for the current site/file

    Returns:
        A DataFrame (possibly empty) with the rows representing the report
    """

    inserted_timestamps: pd.Series = new_dt_index.difference(old_dt_index).to_series(name='')
    grouped: SeriesGroupBy = inserted_timestamps.groupby(
        inserted_timestamps.diff()  # Find each timestamp's increment from its predecessor
        .bfill()  # Fill in the first one (which does not have a predecessor)
        .ne(pd.Timedelta(sampling_interval))  # Mark if it's bigger than expected (so, a gap)
        .cumsum()  # This increments after each gap
    )

    first: pd.Series = grouped.first()
    last: pd.Series = grouped.last()

    def make_text(n: int) -> str:
        return f'Unknown; {n} NA-filled record{"s" if n > 1 else ""} inserted and {seqno_column} renumbered.'

    report: pd.DataFrame = pd.DataFrame(
        dict(
            zip(
                qa_report_columns,
                [
                    first,
                    last,
                    'All',
                    'Yes',
                    (((last - first) / sampling_interval).astype(int) + 1).apply(make_text),
                ],
            )
        )
    )

    if not report.empty:
        logger.info('Missing samples found.')

    return report


@log_func
def run_qa(frames: Frames, qa_range: list[str] | None) -> tuple[bool, bool, bool]:
    """Run data integrity checks, make any corrections possible, and report results for both data notes in the output and interactive display.

    1. Test for duplicates, both repeated whole samples and samples with repeated timestamps but distinct variable values.

    2. Test for two kinds of data dropout:
        - Missing values in individual columns/variables
        - Missing samples/rows, constituding a gap in the regular time series

       In the case of missing samples, restore the regular time series by inserting rows with the expected timestamps and sequence numbers
       --the latter will be renumbered--, and with NaNs for all the other columns.

    3. In the test for duplicates, the sequence number column (seqno_column) is ignored. This column is fairly meaningless
       and gets reassigned at the end, erasing any effects of concatenation, duplicate removal, and gap filling.

    4. In Append mode, analyzing the combined dataset could potentially find the same issues found previously, leading to redundant report entries.
       However, since missing samples and duplicate whole samples result in corrected data, and duplicate timestamps prevent saving and appending
       altogether, the only test for which it is important to limit the analysis to only the QA range indicated is the one for missing values
       in individual variables.

    The report is a DataFrame ("notes") with zero or more rows and the following columns:
    - The timestamps of any duplicates;
    - The first and last timestamps of the run of missing data (equal in the case of a singleton missing value);

        Parameters:

    Parameters:
        frames      The four DataFrames (data, station, meta, notes) for one file:
                        data and notes may be modified, station is input only, meta is not used.
        qa_range    If not None, the range of timestamps [start, end] to be sanity-checked (in Append mode)

    Returns:
        Duplicate samples found?
        Missing values found?
        Missing samples found?
    
    Raises:
        TimestampColumnNotFoundError     Passed through 
    """

    # NOTE: _verify_standard_columns() raises an exception if it cannot unambiguously identify the timestamp column.
    #       Let caller deal with it.
    _verify_standard_columns(frames)
    sampling_interval: pd.Timedelta = _get_sampling_interval(frames.station)
    df_data: pd.DataFrame = frames.data
    df_notes: pd.DataFrame = frames.notes

    # NOTE: _report_duplicates() raises an exception if it finds duplicate timestamps with
    #       distinct variable values. Let caller deal with it.
    duplicates_report: pd.DataFrame = _report_duplicates(df_data, sampling_interval)
    duplicates_found: bool = bool(len(duplicates_report))
    original_size: int = len(df_data)
    df_data = (
        df_data.drop_duplicates(subset=df_data.columns.drop(seqno_column), ignore_index=True)
        if duplicates_found
        else df_data
    )
    if duplicates_found:
        logger.info('Duplicates found. Original size: %s. Deduplicated size: %s.', original_size, len(df_data))

    variable_columns: pd.Index[str] = df_data.columns.drop([timestamp_column, seqno_column])
    s_qa_range: pd.Series[bool] | slice = (
        df_data[timestamp_column].between(qa_range[0], qa_range[1]) if qa_range else slice(None)
    )
    missing_value_columns: pd.Series = df_data.loc[s_qa_range, variable_columns].isna().sum()
    missing_values_found: bool = bool(missing_value_columns.sum())

    missing_values_report: pd.DataFrame
    if missing_values_found:
        # Note that this is the one test that needs to be limited to data not previously analyzed, to avoid double reporting.
        missing_values_report = pd.concat(
            [
                _report_missing_column_values(df_data, col, s_qa_range)
                for col in variable_columns[missing_value_columns.astype(bool)]
            ]
        )
    else:
        logger.info('No missing values found. Moving on to look for missing samples.')
        missing_values_report = pd.DataFrame([], columns=qa_report_columns)

    original_index: pd.DatetimeIndex = pd.DatetimeIndex(df_data[timestamp_column])
    df_data = _fill_missing_rows(df_data, sampling_interval)
    new_index: pd.DatetimeIndex = pd.DatetimeIndex(df_data[timestamp_column])
    missing_samples_report: pd.DataFrame = _report_missing_samples(original_index, new_index, sampling_interval)
    missing_samples_found: bool = bool(len(missing_samples_report))

    df_notes = pd.concat(
        [df_notes, duplicates_report, missing_values_report, missing_samples_report]
    ).sort_values(['Start of issue', 'End of issue'])
    frames.notes = df_notes.reset_index(drop=True)
    frames.data = df_data

    return duplicates_found, missing_values_found, missing_samples_found


@log_func
def append(base_frames: Frames, new_frames: Frames) -> tuple[Frames, list[str]]:
    """Append new sensor data to an existing set.

    The data already in memory is considered the new file, with the newly loaded data the base file to which the new file is
    to be appended.

    Concatenate the sensor data; use the metadata and station data from the new file, and keep the notes from the base file. New
    QA sanity checks will be performed on any part of the combined data that has not been QA-ed before. Determine the time
    range of the samples that still need to be QA-ed.

    Limitations:
        This assumes that the new file is newer than the base file, meaning that the timestamps in the base file are older
        and the new file's timestamps neatly follow after those of the base. This function handles exceptions to this
        assumption by sorting the time series after concatenation and by adjusting the way the QA range is determined.
        But for the meta- and station data, the new file's versions always replace the base file's. This could be fixed by
        comparing file creation/modification times, but this may not be reliable due, among other things, to the possibility
        of the base file (an Excel file) having been edited.

    Parameters:
        base_frames         The three or four DataFrames (data, meta, station, possibly notes) from the newly loaded base file
        new_frames          The three or four DataFrames (data, meta, station, possibly notes) from the previously loaded new file

    Returns:
        The four DataFrames for the combined files
        The time range, as a tuple (start, end), of the combined time series that still needs to be QA-ed

    Raises:
        UnmatchedColumnsError   if the lists of variables (columns other than timestamp and sequence number)
                                do not match between the two files
    """

    # Sanity check: yes, the schema may evolve, but the two files must have at least some columns in common.
    # This should catch the most egregious mistakes, trying to combine files from completely different sets of sensors,
    # while not causing too many false rejections.
    df_base: pd.DataFrame = base_frames.data
    df_new: pd.DataFrame = new_frames.data
    base_columns: pd.Index = df_base.columns
    new_columns: pd.Index = df_new.columns
    if (
        base_columns.drop([timestamp_column, seqno_column])
        .intersection(new_columns.drop([timestamp_column, seqno_column]))
        .empty
    ):
        raise UnmatchedColumnsError(
            'The two files are not compatible because their column lists are completely different. '
            + 'They are probably not from the same source.'
        )

    combined_frames: Frames = Frames()

    # Concatenate the actual data; put the time series in order (making it independent of whether the "new" file is actually
    # newer or not); reset the index (leave renumbering the sequence number column till after sanity checks).
    # Pandas concat already deals with any changes to the column list mostly in the way you'd expect:
    #   - Columns of the same name are concatenated regardless of the order in which they appear in the list.
    #       - Their position in the list is the same as in the new file; this allows any reshuffling to take hold and not be undone.
    #   - In case of a change in column order, the first-mentioned frame prevails--in this case, the new file.
    #   - A new column (not present in the base file) appears in the rightmost position in the list.
    #   - A dropped column (not present in the new file) ends up at the end of the list; this needs to be corrected separately.
    #   - A renamed column looks like a combination of a dropped column and a new column; this can be consolidated later, once
    #     we have a mechanism for loading metadata that includes column aliases.
    combined_frames.data = (
        pd.concat([df_new, df_base]).sort_values(timestamp_column).reset_index(drop=True)
    )

    # Fix up the case of dropped column(s). See the fourth item in the previous comment.
    dropped_columns: pd.Index = base_columns.difference(new_columns)
    added_columns: pd.Index = new_columns.difference(base_columns)
    combined_columns: list = combined_frames.data.columns.to_list()
    for col in dropped_columns:
        idx: int = base_columns.get_loc(col) + 1

        # Skip to the next column that was kept in the new file
        while (idx < len(base_columns) and base_columns[idx] not in new_columns):
            idx += 1

        # If no kept columns found after this one, it and any dropped columns after it can just stay at the end of the list.
        if idx >= len(base_columns):
            continue

        # Move the dropped column to just before the next kept column
        combined_columns.insert(
            combined_columns.index(base_columns[idx]),
            combined_columns.pop(combined_columns.index(col)),
        )

    combined_frames.data.columns = combined_columns

    # Use the newest info (from the new file to be appended) for meta- and station data. In case of schema or content
    # evolution, this keeps each output file up to date with the standards at the time of saving.
    # TODO: Fix up how this could mess up the Columns worksheet, losing info for dropped columns. But these worksheets will change anyway.
    combined_frames.meta = new_frames.meta
    combined_frames.station = new_frames.station

    if not base_frames.meta.equals(new_frames.meta):
        logger.warning('The metadata worksheets do not match. Keep the newer one.')

    if not base_frames.station.equals(new_frames.station):
        logger.warning('The station worksheets do not match. Keep the newer one.')

    # Normally, we expect the most recently loaded file (the base) to be the older one, to which the data loaded earlier (the new)
    # will be appended.
    # But we can handle the reverse situation. The only criterion for which file is older is simple: whichever one has the older
    # of the starting timestamps. Any other relationships between the two time series (end timestamp vs end or starting timestamp)
    # get handled by how we set the QA range.
    older: pd.DataFrame = (
        df_base if df_base[timestamp_column].iloc[0] <= df_new[timestamp_column].iloc[0] else df_new
    )
    newer: pd.DataFrame = (
        df_new if df_base[timestamp_column].iloc[0] <= df_new[timestamp_column].iloc[0] else df_base
    )

    if df_base[timestamp_column].iloc[0] > df_new[timestamp_column].iloc[0]:
        logger.warning(
            'Data in the "new" file is older than that in the base file. '
            + 'If the column order has changed, the result adopts that of the "new" (but older) file. '
            + 'If any columns have been added or dropped, the corresponding entries in Notes may point to the wrong timestamps.'
        )

    # Updating the frame store triggers a new QA process. Limit this to at most the data from the existing file,
    # up to and including the first sample in the new data. If the existing has already been QA-ed, as indicated
    # by the presence of a Notes worksheet, only look at the transition from existing to new data, to detect
    # a possible gap or overlap.
    # Normally, newer_first = older_last + sampling_interval.
    #   newer_first > older_last  + sampling_interval ==> gap
    #   newer_first <= older_last                     ==> overlap
    older_last: pd.Timestamp = older[timestamp_column].iloc[-1]
    newer_first: pd.Timestamp = newer[timestamp_column].iloc[0]

    # qa_range is [start, end]
    qa_range: list[str] = ['', str(max(older_last, newer_first))]  # Fill in start later

    # If there's a Notes worksheet in the base file (the one to be appended to), copy it over and append
    # the new file's notes (generated in the current run).
    # If not, just copy over the new notes.
    if base_frames.notes is not None and not base_frames.notes.empty:
        combined_frames.notes = pd.concat([base_frames.notes, new_frames.notes])
        qa_range[0] = str(min(older_last, newer_first))
    else:
        combined_frames.notes = new_frames.notes
        qa_range[0] = str(df_base[timestamp_column].min())

    # If there are any schema changes, record the transitions.
    # For now, don't worry about newer and older, overlaps and gaps; assume that the "new" file is indeed new
    # and fits perfectly tip to tail.
    combined_frames.notes = pd.concat(
        [
            combined_frames.notes,
            pd.DataFrame(
                [
                    [newer_first, newer_first, col, 'No', 'New variable name introduced.']
                    for col in added_columns
                ],
                columns=qa_report_columns,
            ),
            pd.DataFrame(
                [
                    [newer_first, newer_first, col, 'No', 'Variable name dropped.']
                    for col in dropped_columns
                ],
                columns=qa_report_columns,
            ),
        ]
    )

    return combined_frames, qa_range
