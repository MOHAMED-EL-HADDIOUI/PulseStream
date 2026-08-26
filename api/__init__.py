"""PulseStream realtime API + sink service package.

Modules:
    main         -- FastAPI application (port 8002)
    deps         -- shared FastAPI dependencies (auth, DB, ClickHouse, Redis, Trino)
    ingest       -- REST ingestion app (port 8090)
    sink_service -- Kafka -> ClickHouse/Postgres/Redis sink (standalone process)
    routers.*    -- one APIRouter per domain
"""
