"""Track which calibration coupons trained a match and suspend affected estimation."""
from psycopg.types.json import Jsonb

_INVALIDATE = """
    UPDATE repair_matches SET invalidated_at=now(),invalidated_by=%s,invalidation_reason=%s
    WHERE invalidated_at IS NULL
      AND job_id IN (SELECT job_id FROM match_samples WHERE sample_code=%s)
    RETURNING job_id,socket
"""

_PENDING_LOCKS = """
    UPDATE bead_locks SET status='withdrawn',withdrawn_at=now(),withdrawal_note=%s
    WHERE status='locked'
      AND matching_job_id IN (SELECT job_id FROM repair_matches WHERE invalidated_at IS NOT NULL)
    RETURNING id,socket,bead_code
"""


def invalidate_for_sample(conn, sample_code, actor_id, reason):
    """Invalidate every not-yet-invalidated match trained on the withdrawn coupon.

    Archived evidence is untouched; only the invalidation marker is stamped.
    Pending reservations that cited an invalidated match are released so the seat
    can be matched again; witnessed placements stay archived as they were.
    """
    rows = conn.execute(_INVALIDATE, (actor_id, reason, sample_code)).fetchall()
    pending = conn.execute(_PENDING_LOCKS, (f"{reason} (pending reservation released)",)).fetchall()
    return {
        "invalidated_jobs": [row["job_id"] for row in rows],
        "affected_sockets": sorted({row["socket"] for row in rows}),
        "released_locks": [row["id"] for row in pending],
    }


def enqueue_recompute(conn, socket, medium):
    """Queue one fresh match for a socket unless a matching job is already pending."""
    payload = Jsonb({"socket": socket, "medium": medium})
    row = conn.execute("""
        INSERT INTO jobs(kind,payload) VALUES ('bead_match',%s)
        ON CONFLICT ((payload->>'socket')) WHERE kind='bead_match' AND status='queued'
        DO NOTHING
        RETURNING id
        """, (payload,)).fetchone()
    return row["id"] if row else None


def latest_match(conn, socket):
    return conn.execute("""
        SELECT * FROM repair_matches WHERE socket=%s ORDER BY job_id DESC LIMIT 1
        """, (socket,)).fetchone()


def is_suspended(row):
    """A match offers no usable estimate once invalidated or if panel validation failed."""
    if row is None:
        return False
    reference = row["evidence"].get("reference") or {}
    passed = bool(reference.get("within_validation_threshold"))
    return row["invalidated_at"] is not None or not passed


def calibration_ready(conn, medium):
    """At least three panels with five retained observations, as training requires."""
    row = conn.execute("""
        SELECT count(*) AS panels FROM (
            SELECT panel FROM adhesive_samples
            WHERE medium=%s AND withdrawn_at IS NULL GROUP BY panel HAVING count(*)>=5
        ) sufficient
        """, (medium,)).fetchone()
    return row["panels"] >= 3


def suspended_sockets(conn, medium):
    """Sockets whose newest match is invalidated or failed whole-panel validation."""
    rows = conn.execute("""
        SELECT DISTINCT ON (socket) socket FROM repair_matches
        WHERE medium=%s ORDER BY socket,job_id DESC
        """, (medium,)).fetchall()
    return [row["socket"] for row in rows if is_suspended(latest_match(conn, row["socket"]))]


def requeue_suspended(conn, medium):
    """Offer a fresh calculation to seats waiting on a better calibration set.

    Nothing is queued while the retained coupons cannot satisfy grouped validation,
    so seats stay suspended until a new coupon widens the calibration set.
    """
    if not calibration_ready(conn, medium):
        return []
    jobs = []
    for socket in suspended_sockets(conn, medium):
        job_id = enqueue_recompute(conn, socket, medium)
        if job_id is not None:
            jobs.append(job_id)
    return jobs
