"""Tests for the USC source credit parser."""

import pytest

from scripts.federal.parse_public_law_cites import parse_source_credit

# The worked example from the module docstring.
DOCSTRING_EXAMPLE = (
    "R.S. §1979; Pub. L. 96-170, §1, Dec. 29, 1979, 93 Stat. 1284;\n"
    "     Pub. L. 104-317, title III, §309(c), Oct. 19, 1996, 110 Stat. 3853."
)


def assert_fields(cite: dict, **expected) -> None:
    assert {key: cite.get(key) for key in expected} == expected


def test_docstring_example():
    revised, first, second = parse_source_credit(DOCSTRING_EXAMPLE)

    assert_fields(revised, type="revised_statutes", display="R.S. §1979")
    assert_fields(
        first,
        type="public_law",
        display_id="Pub. L. 96-170",
        section="1",
        date="1979-12-29",
        stat_volume=93,
        stat_page=1284,
        stat_at_large="93 Stat. 1284",
        display="Pub. L. 96-170, §1, Dec. 29, 1979, 93 Stat. 1284",
    )
    assert "title_roman" not in first
    assert_fields(
        second,
        type="public_law",
        display_id="Pub. L. 104-317",
        title_roman="III",
        section="309(c)",
        date="1996-10-19",
        stat_at_large="110 Stat. 3853",
        display="Pub. L. 104-317, title III, §309(c), Oct. 19, 1996, 110 Stat. 3853",
    )


def test_public_law_with_en_dash():
    (cite,) = parse_source_credit("Pub. L. 99–514, §2, Oct. 22, 1986, 100 Stat. 2095")

    assert_fields(cite, type="public_law", display_id="Pub. L. 99-514", section="2")


def test_public_law_omits_fields_missing_from_the_credit():
    (cite,) = parse_source_credit("Pub. L. 107-296, title XVII, §1704(e)(1)(A)")

    assert_fields(cite, title_roman="XVII", section="1704(e)(1)(A)")
    assert not {"date", "stat_volume", "stat_page", "stat_at_large"} & cite.keys()


@pytest.mark.parametrize("prefix", ["", "Act ", "Act of "])
def test_act_before_public_law_numbers(prefix):
    raw = f"{prefix}July 30, 1947, ch. 388, 61 Stat. 633"
    (cite,) = parse_source_credit(raw)

    assert_fields(
        cite,
        type="act",
        date_text="July 30, 1947",
        date="1947-07-30",
        chapter="388",
        stat_volume=61,
        stat_page=633,
        stat_at_large="61 Stat. 633",
        display=raw,
    )


@pytest.mark.parametrize(
    ("written", "month"),
    [
        ("Jan.", "01"),
        ("Feb.", "02"),
        ("Mar.", "03"),
        ("Apr.", "04"),
        ("May", "05"),
        ("June", "06"),
        ("July", "07"),
        ("Aug.", "08"),
        ("Sept.", "09"),
        ("Oct.", "10"),
        ("Nov.", "11"),
        ("Dec.", "12"),
    ],
)
def test_month_spellings(written, month):
    (cite,) = parse_source_credit(f"{written} 3, 1911, ch. 231, 36 Stat. 1167")

    assert_fields(cite, type="act", date=f"1911-{month}-03")


@pytest.mark.parametrize("raw", ["", " ; "])
def test_empty_credit(raw):
    assert parse_source_credit(raw) == []


def test_unrecognised_segment_is_kept():
    cites = parse_source_credit("see note below; R.S. §1979")

    assert cites[0] == {"type": "other", "display": "see note below"}
    assert_fields(cites[1], type="revised_statutes", display="R.S. §1979")
