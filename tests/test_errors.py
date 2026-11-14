# coding: utf-8
"""Tests of the mapping of Onedata REST errors to PyFilesystem errors."""

__author__ = "Bartosz Walkowicz"
__copyright__ = "Copyright (C) 2026 Onedata (onedata.org)"
__license__ = "This software is released under the MIT license cited in LICENSE.txt"

# The tests compare exact classes: isinstance would accept a subclass.
# pylint: disable=unidiomatic-typecheck

import os
import sys

import pytest
from onedatafilerestclient import OnedataRESTError

# PyFilesystem's `fs` is imported first, with this repository's paths left out:
# the repository's own `fs` directory would shadow it (as in
# tests/fs/onedatarestfs/test_onedatarestfs.py)
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_original_path = sys.path[:]
sys.path[:] = [path for path in sys.path if os.path.abspath(path or ".") != _REPO_ROOT]
import fs.errors as fs_errors  # noqa: E402  # pylint: disable=wrong-import-position

sys.path[:] = _original_path

try:
    # the installed package
    from fs.onedatarestfs.errors import rest_error_to_fserror
except ModuleNotFoundError:
    # the sources of this repository
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "fs"))
    from onedatarestfs.errors import rest_error_to_fserror

_PATH = "/space/dir/file.txt"


@pytest.mark.parametrize(
    "http_code, errno, exp_error_class",
    [
        # Oneprovider before 26.0 sends every POSIX error with 400
        (400, "enoent", fs_errors.ResourceNotFound),
        (400, "eacces", fs_errors.PermissionDenied),
        (400, "eexist", fs_errors.FileExists),
        (400, "enotempty", fs_errors.DirectoryNotEmpty),
        (400, "enospc", fs_errors.InsufficientStorage),
        # from 26.0 the code depends on the errno
        (404, "enoent", fs_errors.ResourceNotFound),
        (403, "eacces", fs_errors.PermissionDenied),
        (403, "eperm", fs_errors.PermissionDenied),
        (409, "eexist", fs_errors.FileExists),
        (409, "enotempty", fs_errors.DirectoryNotEmpty),
        (409, "enospc", fs_errors.InsufficientStorage),
        (409, "ecanceled", fs_errors.OperationFailed),
        (500, "eio", fs_errors.OperationFailed),
        (503, "etimedout", fs_errors.OperationTimeout),
    ],
)
def test_posix_error_is_mapped_by_errno_whatever_its_http_code(
    http_code, errno, exp_error_class
):
    """A POSIX error maps by its errno, whatever its HTTP code."""
    error = OnedataRESTError(http_code, "posix", "description", {"errno": errno})

    assert type(rest_error_to_fserror(error, path=_PATH)) is exp_error_class


@pytest.mark.parametrize("http_code", [400, 404])
def test_enotdir_of_get_attributes_is_resource_not_found(http_code):
    """An `enotdir` from getting attributes means the path doesn't exist."""
    error = OnedataRESTError(http_code, "posix", "description", {"errno": "enotdir"})

    fserror = rest_error_to_fserror(error, path=_PATH, request="get_attributes")

    assert type(fserror) is fs_errors.ResourceNotFound


@pytest.mark.parametrize(
    "http_code, category, exp_error_class",
    [
        (404, "notFound", fs_errors.ResourceNotFound),
        (400, "badValueFilePath", fs_errors.InvalidCharsInPath),
        (416, "badValueRange", fs_errors.FSError),
        (500, "internalServerError", fs_errors.FSError),
    ],
)
def test_other_error_is_mapped_by_http_code(http_code, category, exp_error_class):
    """An error of another category maps by its HTTP code."""
    error = OnedataRESTError(http_code, category, "description", None)

    assert type(rest_error_to_fserror(error, path=_PATH)) is exp_error_class
