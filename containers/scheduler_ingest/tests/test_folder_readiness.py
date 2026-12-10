from datetime import datetime, timezone

import pytest

from libs.ipc import folder_reader


@pytest.mark.parametrize(
    ("minute", "canary_ready", "default_ready"),
    [(14, False, False), (15, True, False), (20, True, True)],
)
def test_close_grace_preserves_bucket_length(monkeypatch, tmp_path, minute, canary_ready, default_ready):
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return datetime(2026, 12, 1, 9, minute, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr(folder_reader, "datetime", Clock)
    folder = tmp_path / "20261201" / "0900"
    folder.mkdir(parents=True)
    progress = folder_reader.Progress(str(tmp_path / "progress.json"))
    canary = folder_reader.FolderReader(str(tmp_path), progress, 10, close_grace_minutes=5)
    default = folder_reader.FolderReader(str(tmp_path), progress, 10)
    assert bool(list(canary.iter_ready_folders())) is canary_ready
    assert bool(list(default.iter_ready_folders())) is default_ready
