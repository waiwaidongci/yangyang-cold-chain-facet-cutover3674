"""Compatibility facade for the segmented loading/stowage domain.

The implementation lives in :mod:`service.domain.stowage`; this module re-exports
its public planning and action API for callers that import the ``loading`` name.
"""
from .stowage import (  # noqa: F401
    ALGORITHM,
    BASIS_SCHEMA,
    TIE_BREAK,
    ACTIONS,
    REPLAY_NAMES,
    configure,
    plan_stowage,
    solve_prepared,
    exact_select,
    evaluate_selection,
    normalize_segments,
    coerce_candidate,
    prepare_candidates,
    register_truck,
    register_cargo,
    search_cargo,
    recommend_stowage,
    record_capacity_reduction,
    confirm_loading,
    read_certificate,
    certificate_history,
    stowage_ledger,
    truck_status,
    regroup_stowage,
    register_route,
    ingest_cargo,
    index_cargo,
    recommend,
    search,
    confirm,
    reduce_capacity,
)
