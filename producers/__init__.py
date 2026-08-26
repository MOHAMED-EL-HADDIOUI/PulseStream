"""PulseStream event producers.

Three simulated source systems feeding the raw ingestion lanes:

* sensor_producer      -> raw.events          (Avro, Event v1/v2)
* transaction_producer -> raw.transactions    (Avro) + raw.transactions.spark (JSON mirror)
* log_producer         -> raw.logs            (Avro)

Run them together with `python producers/run_all.py` (see producers/README.md).
All wire formats, topic names and id conventions follow docs/DATA_CONTRACTS.md.
"""

__all__ = [
    "base",
    "log_producer",
    "run_all",
    "sensor_producer",
    "transaction_producer",
]
