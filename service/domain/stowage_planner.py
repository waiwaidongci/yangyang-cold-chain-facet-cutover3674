"""Compatibility facade for the pure segmented-stowage planner."""
from .stowage import *  # noqa: F401,F403
from . import stowage as _impl


def __getattr__(name):
    return getattr(_impl, name)
