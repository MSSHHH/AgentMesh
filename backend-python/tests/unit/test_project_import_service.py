"""Unit coverage for bounded project source imports."""

import pytest

from shrimpcrab.projects.import_service import (
    collect_uploaded_entries,
    import_public_git,
    validate_public_git_remote,
)


@pytest.mark.unit
def test_folder_import_strips_browser_root_and_ignores_generated_directories() -> None:
    entries = collect_uploaded_entries(
        [
            ("demo/src/main.py", b"print('ok')"),
            ("demo/node_modules/pkg/index.js", b"ignored"),
            ("demo/.git/config", b"ignored"),
        ],
        max_entries=10,
        max_bytes=100,
    )

    assert entries == {"src/main.py": b"print('ok')"}


@pytest.mark.unit
def test_folder_import_rejects_traversal_and_limits() -> None:
    with pytest.raises(ValueError, match="路径不安全"):
        collect_uploaded_entries(
            [("../secret.txt", b"no")],
            max_entries=10,
            max_bytes=100,
        )
    with pytest.raises(ValueError, match="不能超过"):
        collect_uploaded_entries(
            [("a.txt", b"1234")],
            max_entries=10,
            max_bytes=3,
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "remote",
    [
        "file:///tmp/repo",
        "https://user:secret@example.com/repo.git",
        "http://127.0.0.1/repo.git",
        "http://10.0.0.5/repo.git",
        "https://service.internal/repo.git",
    ],
)
def test_git_import_rejects_non_public_remotes(remote: str) -> None:
    with pytest.raises(ValueError):
        validate_public_git_remote(remote)


@pytest.mark.unit
def test_git_import_accepts_public_https_remote() -> None:
    assert validate_public_git_remote("https://github.com/example/demo.git") == "https://github.com/example/demo.git"


@pytest.mark.unit
def test_git_import_rejects_option_like_branch_before_running_git() -> None:
    with pytest.raises(ValueError, match="分支名无效"):
        import_public_git(
            "https://github.com/example/demo.git",
            branch="--upload-pack=evil",
            max_entries=10,
            max_bytes=100,
        )
