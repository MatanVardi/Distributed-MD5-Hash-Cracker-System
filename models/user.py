from sqlalchemy import REAL, CheckConstraint, text
from sqlalchemy.orm import Integer, Mapped, String, mapped_column

from common.base import Base


class User(Base):
    __tablename__ = "users"
    user_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username_hash: Mapped[str] = mapped_column(String, nullable=False, unique=True)
    salt: Mapped[str] = mapped_column(String, nullable=False)
    password_hash: Mapped[str] = mapped_column(String, nullable=False)
    is_admin: Mapped[int] = mapped_column(
        Integer,
        CheckConstraint("is_admin IN (0, 1)", name="ck_users_is_admin_bool"),
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    is_blocked: Mapped[int] = mapped_column(
        Integer,
        CheckConstraint("is_blocked IN (0, 1)", name="ck_users_is_blocked_bool"),
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    created_at: Mapped[float] = mapped_column(REAL, nullable=False)
    last_login_at: Mapped[float | None] = mapped_column(REAL, nullable=True)
    

