import re
from pathlib import Path

from functions.utils import generate_filename, hash_data


def test_hash_data_is_order_independent():
    a = {"id": 1, "title": "Engineer"}
    b = {"title": "Engineer", "id": 1}
    assert hash_data(a) == hash_data(b)


def test_hash_data_differs_for_different_payloads():
    a = [{"id": 1, "title": "Engineer"}]
    b = [{"id": 2, "title": "Designer"}]
    assert hash_data(a) != hash_data(b)


def test_hash_data_is_deterministic():
    payload = [{"id": 1, "title": "Engineer"}]
    assert hash_data(payload) == hash_data(payload)


def test_generate_filename_matches_expected_pattern():
    base_path = Path("/tmp/some/base")
    result = generate_filename(base_path)

    assert result.parent == base_path
    assert re.match(r"^\d{2}:\d{2}:\d{2}_jobs\.json$", result.name)
