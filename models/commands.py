from sqlalchemy import REAL, CheckConstraint, ForeignKey, Integer, String, text
from sqlalchemy.orm import Mapped, mapped_column

from common.base import Base


class Command(Base):  
    __tablename__ = "commands"

    command_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    command: Mapped[str] = mapped_column(
        String,
        CheckConstraint(
            "command IN ('BLOCK_USER', 'UNBLOCK_USER', 'SET_CHUNK_SIZE')",
            name="ck_commands_command",
        ),
        nullable=False,
    )
    argument: Mapped[int] = mapped_column(Integer, nullable=False)  
    created_by: Mapped[int] = mapped_column(
        Integer, ForeignKey("users.user_id"), nullable=False
    )
    created_at: Mapped[float] = mapped_column(REAL, nullable=False)
    status: Mapped[str] = mapped_column(
        String,
        CheckConstraint(
            "status IN ('PENDING', 'DONE', 'FAILED')",
            name="ck_commands_status",
        ),
        nullable=False,
        default="PENDING",
        server_default=text("'PENDING'"),
    )
    done_at: Mapped[float | None] = mapped_column(REAL, nullable=True)
    result: Mapped[str | None] = mapped_column(String, nullable=True) 
