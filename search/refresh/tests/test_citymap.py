"""Which edition of the city map a run starts from, and what it keeps."""

import citymap
import pytest


def put(state, *versions):
    for v in versions:
        d = state / "map" / str(v)
        d.mkdir(parents=True)
        (d / "rows.parquet").write_text(str(v))


def test_starts_from_the_live_build_not_from_one_that_never_went_live(tmp_path):
    put(tmp_path, 100, 200, 300)
    assert citymap.start_from(tmp_path, 200).name == "200"


def test_starts_from_the_newest_before_live_when_live_had_no_map(tmp_path):
    put(tmp_path, 100, 200, 400)
    assert citymap.start_from(tmp_path, 300).name == "200"


def test_no_edition_fails_loudly(tmp_path):
    with pytest.raises(RuntimeError, match="no city map edition"):
        citymap.start_from(tmp_path, 5)
    put(tmp_path, 9)
    with pytest.raises(RuntimeError, match="no city map edition"):
        citymap.start_from(tmp_path, 5)


def test_store_keeps_the_live_edition_through_many_failed_deploys(tmp_path):
    put(tmp_path, 1, 2, 100)
    new = tmp_path / "new"
    new.mkdir()
    for v in range(101, 110):
        (new / "rows.parquet").write_text(str(v))
        citymap.store(tmp_path, new, v, live=100)
        assert citymap.start_from(tmp_path, 100).name == "100"
    assert citymap.editions(tmp_path) == list(range(100, 110))  # 1 and 2 are gone
    assert (tmp_path / "map/109/rows.parquet").read_text() == "109"


def test_store_replaces_a_half_written_or_older_copy(tmp_path):
    put(tmp_path, 1, 2)
    (tmp_path / "map/2.part").mkdir()
    new = tmp_path / "new"
    new.mkdir()
    (new / "rows.parquet").write_text("again")
    citymap.store(tmp_path, new, 2, live=1)
    assert (tmp_path / "map/2/rows.parquet").read_text() == "again"
    assert citymap.editions(tmp_path) == [1, 2]
