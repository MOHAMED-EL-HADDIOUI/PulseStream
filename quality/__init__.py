"""PulseStream data-quality platform.

Modules:
    checks     -- Check / CheckResult dataclasses + built-in check registry
    run_suite  -- one-shot CLI: run checks, persist results and scores
    service    -- long-running wrapper exposing Prometheus metrics (:9103)

See quality/README.md for the check catalog and scoring rules.
"""
