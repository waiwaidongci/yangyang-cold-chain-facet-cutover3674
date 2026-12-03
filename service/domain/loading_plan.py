"""Compatibility facade for loading-plan callers; see ``stowage``."""
from .stowage import *  # noqa: F401,F403
from . import stowage as _impl


def __getattr__(name):
    return getattr(_impl, name)
