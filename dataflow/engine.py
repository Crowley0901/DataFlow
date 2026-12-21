"""Pure, independently testable data-quality operations."""
from __future__ import annotations
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile
import numpy as np
import pandas as pd

MAX_BYTES = 10 * 1024 * 1024
MAX_ROWS = 50_000
MAX_COLUMNS = 100


def load_table(raw: bytes, filename: str) -> pd.DataFrame:
    """Read a bounded CSV or the first sheet of a bounded XLSX workbook."""
    if not raw or len(raw) > MAX_BYTES:
        raise ValueError("Upload a non-empty file of 10 MB or less.")
    suffix = Path(filename).suffix.lower()
    if suffix == '.csv':
        try:
            df = pd.read_csv(BytesIO(raw), nrows=MAX_ROWS + 1, encoding='utf-8-sig')
        except UnicodeDecodeError:
            df = pd.read_csv(BytesIO(raw), nrows=MAX_ROWS + 1, encoding='cp1252')
    elif suffix == '.xlsx':
        with ZipFile(BytesIO(raw)) as archive:
            if sum(i.file_size for i in archive.infolist()) > 80 * 1024 * 1024:
                raise ValueError("Workbook is too large after decompression.")
        df = pd.read_excel(BytesIO(raw), engine='openpyxl', nrows=MAX_ROWS + 1)
    else:
        raise ValueError("Only CSV and XLSX files are supported.")
    if len(df) > MAX_ROWS or len(df.columns) > MAX_COLUMNS:
        raise ValueError("Maximum dataset size: 50,000 rows × 100 columns.")
    if df.empty:
        raise ValueError("The dataset must contain at least one data row.")
    df.columns = df.columns.map(str)
    return df


def anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """Flag numeric outliers using Tukey's 1.5×IQR rule, not predictions."""
    records = []
    for col in df.select_dtypes(include='number').columns:
        values = df[col].replace([np.inf, -np.inf], np.nan).dropna()
        if len(values) < 8:
            continue
        q1, q3 = values.quantile([.25, .75]); iqr = q3 - q1
        if iqr <= 0:
            continue
        low, high = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        for idx, value in values[(values < low) | (values > high)].items():
            records.append({'row': int(df.index.get_loc(idx)) + 1, 'column': col,
                            'value': float(value), 'lower_bound': float(low), 'upper_bound': float(high)})
    return pd.DataFrame(records, columns=['row', 'column', 'value', 'lower_bound', 'upper_bound'])


def profile(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({'column': df.columns, 'type': df.dtypes.astype(str).values,
                         'missing': df.isna().sum().values, 'unique': df.nunique().values,
                         'missing_pct': (df.isna().mean().mul(100).round(2)).values})


def clean(df: pd.DataFrame, *, duplicates: bool, whitespace: bool, missing: str) -> tuple[pd.DataFrame, list[dict]]:
    """Return a copy and reproducible audit events; never silently delete anomalies."""
    if missing not in {'keep', 'drop', 'median'}:
        raise ValueError('Invalid missing-value strategy.')
    result = df.copy(deep=True); events = []
    if whitespace:
        count = 0
        for col in result.select_dtypes(include=['object', 'string']).columns:
            old = result[col]
            new = old.map(lambda v: v.strip() if isinstance(v, str) else v)
            count += int(sum(isinstance(v, str) and v != v.strip() for v in old))
            result[col] = new.replace(r'^\s*$', np.nan, regex=True)
        events.append({'operation': 'Trim text / normalize blank strings', 'affected': count, 'unit': 'trimmed cells'})
    if duplicates:
        before = len(result); result = result.drop_duplicates()
        events.append({'operation': 'Remove exact duplicate rows', 'affected': before-len(result), 'unit': 'rows'})
    if missing == 'drop':
        before = len(result); result = result.dropna()
        events.append({'operation': 'Drop rows with missing values', 'affected': before-len(result), 'unit': 'rows'})
    elif missing == 'median':
        before = int(result.isna().sum().sum())
        for col in result.select_dtypes(include='number').columns:
            median = result[col].median()
            if pd.notna(median): result[col] = result[col].fillna(median)
        events.append({'operation': 'Impute numeric missing values (median)', 'affected': before-int(result.isna().sum().sum()), 'unit': 'cells'})
    return result.reset_index(drop=True), events


def summary(df: pd.DataFrame) -> dict:
    return {'rows': len(df), 'columns': len(df.columns), 'missing': int(df.isna().sum().sum()),
            'duplicates': int(df.duplicated().sum()), 'outliers': len(anomalies(df))}
