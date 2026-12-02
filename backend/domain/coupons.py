"""Append dry mock-set observations, withdraw bad coupons and query calibration scope."""
from fastapi import APIRouter, Depends

from core.access import allow
from core.db import transaction
from core.errors import DomainError
from core.locks import hold_calibration
from domain.calibration import invalidate_for_sample, requeue_suspended
from domain.contracts import CouponWithdrawalIn, Medium, SampleIn

router = APIRouter(prefix="/adhesive-coupons", tags=["Matched mock observations"])


def insert_sample(conn, body: SampleIn, *, demo=False):
    conflict = "ON CONFLICT DO NOTHING" if demo else ""
    return conn.execute(f"""
        INSERT INTO adhesive_samples
            (code,panel,medium,dry_r,dry_g,dry_b,set_r,set_g,set_b,reflection_pct)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) {conflict} RETURNING code,panel,medium
        """, (body.code, body.panel, body.medium.value, *body.dry_rgb, *body.cured_rgb,
              body.reflection_pct)).fetchone()


def samples(conn, medium):
    return conn.execute("""
        SELECT * FROM adhesive_samples
        WHERE medium=%s AND withdrawn_at IS NULL ORDER BY panel,code LIMIT 500
        """, (medium,)).fetchall()


def sample_is_retained(conn, code):
    """Whether an observation may still train a model."""
    row = conn.execute("SELECT withdrawn_at FROM adhesive_samples WHERE code=%s", (code,)).fetchone()
    if row is None:
        raise DomainError(404, "Mock observation not found")
    if row["withdrawn_at"] is not None:
        raise DomainError(409, "Mock observation has been withdrawn")
    return row


def record_training_set(conn, job_id, codes):
    if not codes:
        return
    conn.execute("""
        INSERT INTO match_samples(job_id,sample_code)
        SELECT %s,unnest(%s::text[]) ON CONFLICT DO NOTHING
        """, (job_id, list(codes)))


@router.post("", status_code=201)
def enter_sample(body: SampleIn, actor=Depends(allow("admin"))):
    with transaction() as conn:
        hold_calibration(conn)
        row = insert_sample(conn, body)
        if row is None:
            raise DomainError(409, "A mock observation with this code already exists")
        # A newly entered coupon may widen a calibration set that left seats suspended.
        jobs = requeue_suspended(conn, body.medium.value)
        return {**row, "requeued_jobs": jobs}


@router.post("/{code}/withdraw")
def withdraw_sample(code: str, body: CouponWithdrawalIn, actor=Depends(allow("admin"))):
    with transaction() as conn:
        hold_calibration(conn)
        sample_is_retained(conn, code)
        row = conn.execute("""
            UPDATE adhesive_samples SET withdrawn_at=now(),withdrawn_by=%s,withdrawal_note=%s
            WHERE code=%s AND withdrawn_at IS NULL
            RETURNING code,panel,medium
            """, (actor["id"], body.note, code)).fetchone()
        if row is None:
            raise DomainError(409, "Mock observation has already been withdrawn")
        reason = f"Calibration coupon {code} withdrawn: {body.note}"
        outcome = invalidate_for_sample(conn, code, actor["id"], reason)
        jobs = requeue_suspended(conn, row["medium"])
        return {
            "sample": row["code"], "panel": row["panel"], "medium": row["medium"],
            **outcome,
            "requeued_jobs": jobs,
        }


@router.get("/coverage")
def coverage(medium: Medium, _actor=Depends(allow())):
    with transaction() as conn:
        rows = conn.execute("""
            SELECT panel,count(*) FILTER (WHERE withdrawn_at IS NULL) AS sample_count,
                   count(*) FILTER (WHERE withdrawn_at IS NOT NULL) AS withdrawn_count
            FROM adhesive_samples WHERE medium=%s GROUP BY panel ORDER BY panel
            """, (medium.value,)).fetchall()
        return {"medium": medium.value, "panels": rows}
