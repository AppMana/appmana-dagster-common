import dagster
import pytest

from appmana_dagster_common import patches


def test_patches_version_check_and_idempotency(monkeypatch):
    if dagster.__version__ == patches.PATCHED_FOR:
        patches.apply()
        patches.apply()  # idempotent
    else:
        with pytest.raises(RuntimeError, match="written for dagster"):
            patches.check()

    monkeypatch.setattr(dagster, "__version__", "9.99.99")
    with pytest.raises(RuntimeError, match="written for dagster"):
        patches.check()
