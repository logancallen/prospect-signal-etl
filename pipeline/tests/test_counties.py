from prospect_signal.counties import (
    TARGET_COUNTIES,
    TARGET_COUNTY_CODES,
    is_target_county,
    is_target_district,
    normalize_county_code,
    normalize_district,
)


def test_twelve_counties_with_unique_codes():
    assert len(TARGET_COUNTIES) == 12
    assert len(TARGET_COUNTY_CODES) == 12


def test_codes_that_the_old_version_had_wrong():
    assert TARGET_COUNTIES["JACK"][0] == "237"
    assert TARGET_COUNTIES["FOARD"][0] == "155"
    assert TARGET_COUNTIES["KNOX"][0] == "275"
    assert TARGET_COUNTIES["HARDEMAN"][0] == "197"
    for wrong in ("169", "101", "153"):
        assert not is_target_county(wrong)


def test_only_throckmorton_is_district_7b():
    in_7b = [n for n, (_, d) in TARGET_COUNTIES.items() if d == "7B"]
    assert in_7b == ["THROCKMORTON"]


def test_normalizing():
    assert normalize_county_code("9") == "009"
    assert normalize_county_code(" 485 ") == "485"
    assert normalize_county_code("abc") == ""
    assert normalize_district("9") == "09"
    assert normalize_district("7b") == "7B"
    assert normalize_district("07B") == "7B"
    assert is_target_county(77)
    assert is_target_district("09") and is_target_district("7B")
    assert not is_target_district("08")
