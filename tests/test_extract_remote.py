import json
from unittest.mock import patch

import pytest
import requests

from ingestion import extract_remote


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"status {self.status_code}")


@pytest.fixture(autouse=True)
def isolate_project_root(tmp_path, monkeypatch):
    # Keep every test writing under a throwaway directory instead of the
    # real project/data folder.
    monkeypatch.setattr(extract_remote, "PROJECT_ROOT", tmp_path)
    return tmp_path


def test_extract_jobs_writes_file_on_first_run():
    jobs = [{"id": 1, "title": "Backend Engineer"}]
    with patch("requests.get", return_value=FakeResponse({"jobs": jobs})):
        file_path = extract_remote.extract_jobs()

    assert file_path is not None
    assert file_path.exists()
    assert json.loads(file_path.read_text()) == jobs
    assert (file_path.parent / "hash.txt").exists()


def test_extract_jobs_skips_write_when_hash_unchanged():
    jobs = [{"id": 1, "title": "Backend Engineer"}]
    with patch("requests.get", return_value=FakeResponse({"jobs": jobs})):
        first = extract_remote.extract_jobs()
        second = extract_remote.extract_jobs()

    assert first is not None
    assert second is None
    assert len(list(first.parent.glob("*_jobs.json"))) == 1


def test_extract_jobs_raises_on_http_error():
    with patch("requests.get", return_value=FakeResponse({}, status_code=500)):
        with pytest.raises(requests.HTTPError):
            extract_remote.extract_jobs()
