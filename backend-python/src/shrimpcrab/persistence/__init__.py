"""Durable PostgreSQL persistence boundaries."""

from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.models import Base

__all__ = ["Base", "Database"]
