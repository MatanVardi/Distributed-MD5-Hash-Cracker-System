from sqlalchemy import REAL, CheckConstraint, ForeignKey, Integer, String, text
from sqlalchemy.orm import Mapped, mapped_column

from common.base import Base


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        CheckConstraint("range_end >= range_start", name="ck_jobs_range_valid"),
    )

    job_id: Mapped[int] = mapped_column(Integer, primary_key=True)  
    task_type: Mapped[str] = mapped_column(
        String,
        nullable=False,
        default="md5",
        server_default=text("'md5'"),
    )
    target: Mapped[str] = mapped_column(String, nullable=False) 
    range_start: Mapped[int] = mapped_column(Integer, nullable=False)
    range_end: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(
        String,
        CheckConstraint(
            "status IN ('WAITING', 'ASSIGNED', 'DONE', 'FOUND')",
            name="ck_jobs_status",
        ),
        nullable=False,
        default="WAITING",
        server_default=text("'WAITING'"),
    )
    session_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("sessions.session_id"), nullable=True
    )  
    assigned_at: Mapped[float | None] = mapped_column(REAL, nullable=True)
    lease_until: Mapped[float | None] = mapped_column(REAL, nullable=True)  
    finished_at: Mapped[float | None] = mapped_column(REAL, nullable=True)
    found_number: Mapped[int | None] = mapped_column(Integer, nullable=True)
    attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )  
