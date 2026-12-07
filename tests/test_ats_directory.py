"""Tests for the bulk Greenhouse/Lever/Ashby directory.

Run with:
    python3 -m pytest tests/test_ats_directory.py
or:
    python3 tests/test_ats_directory.py
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from sync_ats_directory import load_boards  # noqa: E402


def load_monitor():
    try:
        import IPython  # noqa: F401
    except ImportError:
        ipy = types.ModuleType("IPython")
        disp = types.ModuleType("IPython.display")
        disp.display = lambda *a, **k: None
        ipy.display = disp
        sys.modules["IPython"] = ipy
        sys.modules["IPython.display"] = disp

    spec = importlib.util.spec_from_file_location(
        "entry_level_cs_job_monitor", HERE / "entry_level_cs_job_monitor_colab.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["entry_level_cs_job_monitor"] = module
    spec.loader.exec_module(module)
    module.AUTO_MOUNT_GOOGLE_DRIVE = False
    module.STATE_DB_PATH = str(HERE / "test_job_state.sqlite3")
    return module


def test_directory_is_loaded_and_valid():
    module = load_monitor()
    bulk = [target for target in module.TARGETS if target.get("source") == "ats_directory"]

    assert len(module.CURATED_TARGETS) == len(module.EXPECTED_COMPANIES)
    assert len(bulk) >= 1800, f"expected ~2k directory boards, got {len(bulk)}"
    assert all(target["kind"] in {"greenhouse", "lever", "ashby"} for target in bulk)
    assert all(target["board"] for target in bulk)
    assert all(target["fallback_url"].startswith("http") for target in bulk)
    assert len({target["company"] for target in module.TARGETS}) == len(module.TARGETS)


def test_sync_filters_sort_and_dedupes():
    csv_text = "\n".join(
        [
            "ats,slug,company_name,open_jobs,board_url,api_url",
            "greenhouse,beta,Beta Corp,50,https://boards.greenhouse.io/beta,",
            "lever,alpha,Alpha Inc,200,https://jobs.lever.co/alpha,",
            "ashby,gamma,Gamma,10,https://jobs.ashbyhq.com/gamma,",
            "bamboohr,ignored,Ignored,999,https://example.com,",
            "greenhouse,zero,Zero Jobs,0,https://boards.greenhouse.io/zero,",
            "greenhouse,beta-dup,Beta Corp,25,https://boards.greenhouse.io/beta-dup,",
        ]
    )

    rows = load_boards(csv_text, limit=10, min_jobs=1, max_jobs=None)

    assert [row["slug"] for row in rows] == ["alpha", "beta", "gamma"]
    assert rows[0]["open_jobs"] == 200
    assert all(row["ats"] in {"greenhouse", "lever", "ashby"} for row in rows)

    limited = load_boards(csv_text, limit=2, min_jobs=1, max_jobs=None)
    assert len(limited) == 2
    assert [row["slug"] for row in limited] == ["alpha", "beta"]

    capped = load_boards(csv_text, limit=10, min_jobs=1, max_jobs=100)
    assert [row["slug"] for row in capped] == ["beta", "gamma"]


if __name__ == "__main__":
    test_directory_is_loaded_and_valid()
    test_sync_filters_sort_and_dedupes()
    print("ATS directory tests passed")
