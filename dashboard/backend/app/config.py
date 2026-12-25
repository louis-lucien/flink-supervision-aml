import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5434/supervision")
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:39092")
    flink_rest: str = os.getenv("FLINK_REST", "http://localhost:8081")
    topic_alerts: str = os.getenv("TOPIC_ALERTS", "alertes")
    topic_clean: str = os.getenv("TOPIC_CLEAN", "transactions-propres")
    cors_origins: tuple[str, ...] = tuple(os.getenv("CORS_ORIGINS", "http://localhost:5173").split(","))


settings = Settings()

# Groupes de consommateurs des jobs Flink, dont on affiche le retard (lag).
FLINK_GROUPS = (
    ("aml-01-ingestion", "aml-ingestion", "transactions"),
    ("aml-02-detection", "aml-detection", "transactions-propres"),
)
