"""Queue optical matching and preserve the size/color shortlist for approval."""
from fastapi import APIRouter, Depends
from psycopg.types.json import Jsonb

from core.access import allow
from core.db import transaction
from core.errors import DomainError
from core.jobs import enqueue
from core.locks import share_calibration
from domain.calibration import calibration_ready, is_suspended, latest_match
from domain.contracts import MatchIn
from domain.coupons import record_training_set, samples
from domain.estimator import MAX_CANDIDATE_DELTA, feature, train
from domain.intake import get_socket
from domain.lab import delta_e, from_row
from domain.stock import inventory, physical_fit

router = APIRouter(tags=["Candidate matching"])
SUSPENDED = "Color estimation is suspended for this seat; rerun matching after the calibration set changes"


def load_match(conn, socket, job=None):
    """Return an archived match for inspection; without a job only a usable current one."""
    if job is not None:
        row = conn.execute("SELECT * FROM repair_matches WHERE job_id=%s AND socket=%s",
                           (job, socket)).fetchone()
        if row is None:
            raise DomainError(404, "Completed match for this socket not found")
        return row
    row = latest_match(conn, socket)
    if row is None:
        raise DomainError(404, "Completed match for this socket not found")
    if is_suspended(row):
        raise DomainError(409, SUSPENDED)
    return row


def require_current(conn, socket, job_id):
    """Only a match trained on the retained coupons may back a reservation."""
    row = load_match(conn, socket, job_id)
    if row["invalidated_at"] is not None:
        raise DomainError(409, "Matching run was invalidated by a withdrawn calibration coupon; rerun matching")
    if row["superseded_by"] is not None:
        raise DomainError(409, "Matching run was superseded; reserve from the current match")
    return row


def load_history(conn, socket, limit):
    return conn.execute("""
        SELECT job_id,medium,scored_at,invalidated_at,invalidation_reason,superseded_by,
               COALESCE((evidence->'reference'->>'within_validation_threshold')::boolean,false)
                   AS validation_passed,evidence
        FROM repair_matches WHERE socket=%s ORDER BY job_id DESC LIMIT %s
        """, (socket, limit)).fetchall()


@router.post("/sockets/{socket}/match", status_code=202)
def enqueue_match(socket: str, body: MatchIn, _actor=Depends(allow("operator", "admin"))):
    with transaction() as conn:
        get_socket(conn, socket, lock=True)
        if not calibration_ready(conn, body.medium.value):
            raise DomainError(409, "Mock medium has insufficient color validation; enter more coupons first")
        queued = conn.execute("""
            SELECT id,kind,status,payload FROM jobs
            WHERE kind='bead_match' AND status='queued' AND payload->>'socket'=%s
            """, (socket,)).fetchone()
        if queued:
            if queued["payload"]["medium"] != body.medium:
                raise DomainError(409, "A different mock medium is already queued for this socket")
            queued.pop("payload")
            return queued
        return enqueue(conn, "bead_match", {"socket": socket, "medium": body.medium.value})


@router.get("/sockets/{socket}/match")
def score(socket: str, job: int | None = None, _actor=Depends(allow())):
    with transaction() as conn:
        return load_match(conn, socket, job)


@router.get("/sockets/{socket}/matches")
def history(socket: str, limit: int = 20, _actor=Depends(allow())):
    with transaction() as conn:
        get_socket(conn, socket)
        return {"matches": load_history(conn, socket, max(1, min(limit, 100)))}


def calculate(conn, socket_code, medium):
    # Shared calibration lock: withdrawal of a coupon waits for this run to commit,
    # and this run sees the remaining coupons once a withdrawal has committed.
    share_calibration(conn)
    socket = get_socket(conn, socket_code, lock=True)
    target = from_row(socket, "target")
    fitted, model_evidence, training_codes = train(samples(conn, medium))
    if not model_evidence["within_validation_threshold"]:
        # The whole-panel holdout failed: still archive the run, but the seat stays
        # suspended and is not retried until a new coupon widens the calibration set.
        model_evidence["suspended"] = True
    candidates = []
    for bead in inventory(conn, 150):
        fit = physical_fit(socket, bead)
        predicted = fitted.predict([feature(bead)])[0]
        color_delta = round(delta_e(predicted, target), 4)
        candidates.append({
            "bead_code": bead["code"], "archive_lot": bead["archive_lot"], "available": bead["available"],
            **fit, "predicted_lab": [round(float(value), 4) for value in predicted],
            "delta_e76": color_delta, "within_color_tolerance": color_delta <= MAX_CANDIDATE_DELTA,
        })
    candidates.sort(key=lambda row: (not row["fits"], not row["available"], row["delta_e76"], row["bead_code"]))
    evidence = {"target_lab": [round(value, 4) for value in target],
                "reference": model_evidence, "candidates": candidates}
    queued = conn.execute("""
        SELECT id FROM jobs WHERE kind='bead_match' AND status='queued' AND payload->>'socket'=%s
        """, (socket_code,)).fetchone()
    if queued is None:
        raise DomainError(409, "No pending matching run for this seat")
    previous = latest_match(conn, socket_code)
    conn.execute("""
        INSERT INTO repair_matches(job_id,socket,medium,evidence) VALUES (%s,%s,%s,%s)
        """, (queued["id"], socket_code, medium, Jsonb(evidence)))
    record_training_set(conn, queued["id"], training_codes)
    if (previous is not None and previous["job_id"] != queued["id"]
            and model_evidence["within_validation_threshold"]):
        # A run that cannot be offered must not supersede a result that can.
        conn.execute("""
            UPDATE repair_matches SET superseded_by=%s WHERE job_id=%s AND superseded_by IS NULL
            """, (queued["id"], previous["job_id"]))
    return {"socket": socket_code, "medium": medium, "job_id": queued["id"],
            "candidate_count": len(candidates),
            "physical_fit_count": sum(row["fits"] for row in candidates),
            "suspended": model_evidence["within_validation_threshold"] is False}
