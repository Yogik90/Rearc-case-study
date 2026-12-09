"""Unit tests for the pure (no Spark, no network) parts of the ingestion job."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "ingestion"))

from ingest import (  # noqa: E402
    ACTIVE, REMOVED, BLS_URL, ManifestEntry, RemoteFile, SyncAborted,
    build_user_agent, check_removal_guard, parse_listing, plan_sync,
    population_fingerprint,
)

IIS_LISTING = """<html><head><title>download.bls.gov - /pub/time.series/pr/</title></head><body>
<H1>download.bls.gov - /pub/time.series/pr/</H1><hr>
<pre><A HREF="/pub/time.series/">[To Parent Directory]</A><br><br>
 3/13/2025  8:30 AM          622 <A HREF="/pub/time.series/pr/pr.class">pr.class</A><br>
 5/7/2025  8:30 AM     2340160 <A HREF="/pub/time.series/pr/pr.data.1.AllData">pr.data.1.AllData</A><br>
12/1/2024 10:05 AM        &lt;dir&gt; <A HREF="/pub/time.series/pr/old/">old</A><br>
 5/7/2025  8:30 AM        30412 <A HREF="/pub/time.series/pr/pr.series">pr.series</A><br>
 1/2/2024  9:00 AM          100 <A HREF="https://evil.example.com/pr/pr.txt">pr.txt</A><br>
</pre><hr></body></html>"""


def _m(name, size=622, lm="3/13/2025 8:30 AM", sha="abc", status=ACTIVE):
    return ManifestEntry(name, size, lm, sha, status, "20250101T000000Z", f"/x/{name}")


def _r(name, size=622, lm="3/13/2025 8:30 AM"):
    return RemoteFile(name, BLS_URL + name, size, lm)


# ---------------------------------------------------------------- listing ---
def test_parse_listing_reads_files_sizes_and_dates():
    files = parse_listing(IIS_LISTING, BLS_URL)
    assert set(files) == {"pr.class", "pr.data.1.AllData", "pr.series"}
    assert files["pr.data.1.AllData"].size == 2340160
    assert files["pr.class"].last_modified == "3/13/2025 8:30 AM"
    assert files["pr.class"].url == "https://download.bls.gov/pub/time.series/pr/pr.class"


def test_parse_listing_skips_parent_subdirs_and_other_hosts():
    files = parse_listing(IIS_LISTING, BLS_URL)
    assert "old" not in files            # sub-directory
    assert "pr.txt" not in files         # different host
    assert "[To Parent Directory]" not in files


def test_parse_listing_falls_back_to_hrefs_when_format_changes():
    html = '<ul><li><a href="pr.class">pr.class</a></li><li><a href="../">up</a></li></ul>'
    files = parse_listing(html, BLS_URL)
    assert set(files) == {"pr.class"}
    assert files["pr.class"].size is None  # unknown -> forces hash comparison


# ------------------------------------------------------------------- plan ---
def _kinds(actions):
    return {a.name: a.kind for a in actions}


def test_plan_new_unchanged_check_removed():
    remote = {
        "pr.class": _r("pr.class"),                                   # unchanged
        "pr.series": _r("pr.series", size=999),                       # size changed
        "pr.footnote": _r("pr.footnote"),                             # brand new
    }
    manifest = {
        "pr.class": _m("pr.class"),
        "pr.series": _m("pr.series"),
        "pr.contacts": _m("pr.contacts"),                             # gone at source
    }
    assert _kinds(plan_sync(remote, manifest)) == {
        "pr.class": "unchanged",
        "pr.series": "check",
        "pr.footnote": "new",
        "pr.contacts": "removed",
    }


def test_plan_reappearing_file_is_landed_again():
    remote = {"pr.class": _r("pr.class")}
    manifest = {"pr.class": _m("pr.class", status=REMOVED)}
    assert _kinds(plan_sync(remote, manifest)) == {"pr.class": "new"}


def test_plan_unknown_listing_metadata_forces_check():
    remote = {"pr.class": RemoteFile("pr.class", BLS_URL + "pr.class", None, None)}
    manifest = {"pr.class": _m("pr.class")}
    assert _kinds(plan_sync(remote, manifest)) == {"pr.class": "check"}


def test_plan_already_removed_file_is_not_removed_twice():
    assert plan_sync({}, {"pr.class": _m("pr.class", status=REMOVED)}) == []


def test_rerun_with_no_changes_is_a_noop():
    remote = {n: _r(n) for n in ("a", "b", "c")}
    manifest = {n: _m(n) for n in ("a", "b", "c")}
    assert {a.kind for a in plan_sync(remote, manifest)} == {"unchanged"}


# ------------------------------------------------------------------ guard ---
def test_guard_blocks_empty_listing():
    with pytest.raises(SyncAborted):
        check_removal_guard({}, {"a": _m("a")}, 0.5)


def test_guard_blocks_mass_removal_but_allows_small_one():
    manifest = {n: _m(n) for n in ("a", "b", "c", "d")}
    check_removal_guard({n: _r(n) for n in ("a", "b", "c")}, manifest, 0.5)  # 25% ok
    with pytest.raises(SyncAborted):
        check_removal_guard({"a": _r("a")}, manifest, 0.5)                      # 75% blocked


def test_guard_allows_first_run():
    check_removal_guard({"a": _r("a")}, {}, 0.5)


# ------------------------------------------------------------- population ---
def test_population_fingerprint_ignores_order_and_metadata():
    a = {"data": [{"Year": 2013, "Population": 1}, {"Year": 2014, "Population": 2}], "source": [1]}
    b = {"annotations": {"x": "y"},
         "data": [{"Population": 2, "Year": 2014}, {"Population": 1, "Year": 2013}]}
    assert population_fingerprint(a) == population_fingerprint(b)


def test_population_fingerprint_detects_value_change():
    a = {"data": [{"Year": 2013, "Population": 1}]}
    b = {"data": [{"Year": 2013, "Population": 2}]}
    assert population_fingerprint(a) != population_fingerprint(b)


@pytest.mark.parametrize("payload", [{}, {"data": []}, {"data": "x"}, []])
def test_population_fingerprint_rejects_bad_payload(payload):
    with pytest.raises(ValueError):
        population_fingerprint(payload)


# --------------------------------------------------------------- user agent -
def test_user_agent_requires_contact_email():
    with pytest.raises(ValueError):
        build_user_agent("")
    with pytest.raises(ValueError):
        build_user_agent("just a name")
    assert "jane@example.com" in build_user_agent("Jane Doe <jane@example.com>")
