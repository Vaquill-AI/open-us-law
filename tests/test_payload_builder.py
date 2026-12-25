"""Tests for the canonical payload builder."""

import pytest

from scripts.lib.payload_builder import build_payload, canonicalize


@pytest.mark.parametrize(
    ("alias", "canonical"),
    [
        ("history_notes", "history"),
        ("history_note_raw", "history"),
        ("r2_txt_url", "r2_section_text_url"),
    ],
)
def test_alias_is_renamed(alias, canonical):
    assert canonicalize({alias: "Added 1990"}) == {canonical: "Added 1990"}


@pytest.mark.parametrize(
    "fields",
    [
        {"history": "canonical", "history_notes": "alias"},
        {"history_notes": "alias", "history": "canonical"},
    ],
    ids=["canonical first", "alias first"],
)
def test_canonical_value_wins_over_alias(fields):
    assert canonicalize(fields) == {"history": "canonical"}


def test_build_payload_folds_aliases():
    payload, audit = build_payload({"history_notes": "Added 1990"})

    assert payload["history"] == "Added 1990"
    assert "history_notes" not in payload
    assert audit.deprecated == ()


def test_defaults_are_filled():
    payload, _ = build_payload({"state": "ks"})

    assert payload == {"state": "ks", "jurisdiction": "US", "country_code": "US"}


def test_defaults_do_not_replace_given_values():
    payload, _ = build_payload({"jurisdiction": "PR"})

    assert payload["jurisdiction"] == "PR"


def test_defaults_can_be_turned_off():
    payload, _ = build_payload({"state": "ks"}, fill_defaults=False)

    assert payload == {"state": "ks"}


def test_unknown_key_is_reported_and_kept():
    payload, audit = build_payload({"made_up_key": 1})

    assert payload["made_up_key"] == 1
    assert "made_up_key" in audit.unknown


def test_missing_required_field_is_reported_and_not_invented():
    payload, audit = build_payload({"state": "ks"})

    assert "category" not in payload
    assert "category" in audit.missing_required
    assert "state" not in audit.missing_required
