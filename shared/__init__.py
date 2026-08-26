"""PulseStream shared library.

Import convention (repo root on sys.path, guaranteed by pyproject/conftest):

    from shared.config import Settings, Topics, get_settings
    from shared.kafka_io import EventProducer, EventConsumer, ensure_topics
    from shared.schema_registry import SchemaRegistryClient
    from shared import db, security, metrics, ulid
"""

__version__ = "0.1.0"
