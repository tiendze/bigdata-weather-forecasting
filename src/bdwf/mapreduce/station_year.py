"""Code nhóm viết (không thuộc thuml). Quy ước đầu vào và đầu ra E8."""

INPUT_COLUMNS = ("STATION", "Year", "temperature", "temperature_Quality_Code")
OUTPUT_COLUMNS = (
    "station", "year", "n_records", "n_temperature_valid",
    "missing_ratio_temperature", "mean_temperature",
)
TRIM_CHARS = " \t\r\n\f\v"
TRIM_RE = r"^[ \t\r\n\f\x0b]+|[ \t\r\n\f\x0b]+$"
STATION_RE = r"^[^|\t\r\n]+$"
YEAR_RE = r"^[0-9]{4}$"
TEMPERATURE_RE = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"
