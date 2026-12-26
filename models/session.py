from sqlalchemy import REAL, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from common.base import Base


class UserSession(Base):
    __tablename__ = "sessions"

    session_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(Integer, ForeignKey("users.user_id"), nullable=False)
    ip: Mapped[str] = mapped_column(String, nullable=False)
    port: Mapped[int] = mapped_column(Integer, nullable=False)
    client_name: Mapped[str | None] = mapped_column(String, nullable=True)
    processes: Mapped[int | None] = mapped_column(Integer, nullable=True)
    connected_at: Mapped[float] = mapped_column(REAL, nullable=False)
    last_seen_at: Mapped[float] = mapped_column(REAL, nullable=False)
    disconnected_at: Mapped[float | None] = mapped_column(REAL, nullable=True)
