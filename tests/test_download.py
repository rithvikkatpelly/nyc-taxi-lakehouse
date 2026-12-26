import pytest

from download import fetch


def test_existing_file_is_kept_unless_forced(tmp_path):
    source = tmp_path / "source.txt"
    target = tmp_path / "landing" / "file.txt"

    source.write_text("first")
    assert fetch(source.as_uri(), target) is True
    source.write_text("second")
    assert fetch(source.as_uri(), target) is False
    assert target.read_text() == "first"
    assert fetch(source.as_uri(), target, force=True) is True
    assert target.read_text() == "second"


def test_failed_download_leaves_nothing_behind(tmp_path):
    with pytest.raises(OSError):
        fetch((tmp_path / "missing.txt").as_uri(), tmp_path / "file.txt")
    assert list(tmp_path.iterdir()) == []
