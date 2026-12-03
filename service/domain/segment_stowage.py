"""Compatibility facade for segment-stowage callers.

See :mod:`service.domain.stowage` for the implementation and the business
contract.  Every public name is re-exported here.
"""
from .stowage import *  # noqa: F401,F403
from . import stowage as _impl


def __getattr__(name):
    return getattr(_impl, name)
