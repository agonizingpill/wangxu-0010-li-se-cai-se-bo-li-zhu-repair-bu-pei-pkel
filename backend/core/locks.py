"""Serialize calibration withdrawal against matching runs that use the coupons."""
CALIBRATION_LOCK = 884302


def share_calibration(conn):
    """Hold the calibration lock in shared mode until the current transaction ends."""
    conn.execute("SELECT pg_advisory_xact_lock_shared(%s)", (CALIBRATION_LOCK,))


def hold_calibration(conn):
    """Block matching runs from starting or committing while coupons are withdrawn."""
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (CALIBRATION_LOCK,))
