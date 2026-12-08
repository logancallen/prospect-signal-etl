"""Target geography: the 12 North Central Texas counties.

Codes are API county codes (the 3 digits after the state code 42 in an API
number). They were checked against the Railroad Commission county list on
2026-12-08. Texas Comptroller county codes are a different numbering and must
never be joined against these.
"""

# name -> (API county code, RRC district)
TARGET_COUNTIES = {
    "ARCHER": ("009", "09"),
    "BAYLOR": ("023", "09"),
    "CLAY": ("077", "09"),
    "FOARD": ("155", "09"),
    "HARDEMAN": ("197", "09"),
    "JACK": ("237", "09"),
    "KNOX": ("275", "09"),
    "MONTAGUE": ("337", "09"),
    "THROCKMORTON": ("447", "7B"),
    "WICHITA": ("485", "09"),
    "WILBARGER": ("487", "09"),
    "YOUNG": ("503", "09"),
}

TARGET_COUNTY_CODES = frozenset(code for code, _ in TARGET_COUNTIES.values())
TARGET_DISTRICTS = frozenset(d for _, d in TARGET_COUNTIES.values())


def normalize_county_code(value) -> str:
    """Return a 3-character zero-padded county code, or '' if not numeric."""
    text = str(value).strip()
    if not text.isdigit():
        return ""
    return text.zfill(3)[-3:]


def normalize_district(value) -> str:
    """Return the district as RRC writes it: '09', '7B', '08', '8A'."""
    text = str(value).strip().upper()
    if not text:
        return ""
    if text.isdigit():
        return text.zfill(2)
    return text.lstrip("0")


def is_target_county(value) -> bool:
    return normalize_county_code(value) in TARGET_COUNTY_CODES


def is_target_district(value) -> bool:
    return normalize_district(value) in TARGET_DISTRICTS
