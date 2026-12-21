"""Runtime coordination between the local journal and an external signed anchor.

Normal controller execution requires an already provisioned external checkpoint.
Bootstrap is a separate explicit operation and is never performed implicitly.
"""
from __future__ import annotations

from pathlib import Path

from .handoff_anchor import AnchorError, AnchorSnapshot, SignedHandoffAnchor
from .handoff_journal import HandoffJournalError, verify_handoff_journal


def initialize_handoff_anchor(
    anchor: SignedHandoffAnchor, db_path: str | Path, journal_id: str,
) -> AnchorSnapshot:
    """Explicitly bootstrap an empty external anchor from a fully verified journal."""
    if not isinstance(anchor, SignedHandoffAnchor):
        raise AnchorError("An explicit SignedHandoffAnchor is required.")
    if anchor.read_trusted(journal_id) is not None:
        raise AnchorError("An external checkpoint already exists; bootstrap is not allowed.")
    result = verify_handoff_journal(db_path)
    if not result.get("ok", False) or result.get("truncated", False):
        raise AnchorError("The local handoff journal must pass complete integrity verification before bootstrap.")
    current = AnchorSnapshot(
        sequence=result["event_count"],
        last_hash=result["last_hash"],
        journal_id=journal_id,
    )
    anchor.advance(current)
    return current


def verify_and_advance_handoff_anchor(
    anchor: SignedHandoffAnchor, db_path: str | Path, journal_id: str,
) -> AnchorSnapshot:
    """Verify local history against its trusted prefix and CAS-advance the anchor."""
    if not isinstance(anchor, SignedHandoffAnchor):
        raise AnchorError("An explicit SignedHandoffAnchor is required.")
    trusted = anchor.read_trusted(journal_id)
    if trusted is None:
        raise AnchorError(
            "No external handoff checkpoint exists; explicit operator bootstrap is required."
        )
    result = verify_handoff_journal(
        db_path, checkpoint_sequence=trusted.sequence,
    )
    if not result.get("ok", False) or result.get("truncated", False):
        raise AnchorError("The local handoff journal failed complete integrity verification.")
    current = AnchorSnapshot(
        sequence=result["event_count"],
        last_hash=result["last_hash"],
        journal_id=journal_id,
    )
    proof = None
    if current.sequence > trusted.sequence:
        checkpoint_hash = result.get("checkpoint_hash")
        if not isinstance(checkpoint_hash, str):
            raise AnchorError("The locally verified journal does not contain the anchored prefix.")
        proof = AnchorSnapshot(
            sequence=trusted.sequence,
            last_hash=checkpoint_hash,
            journal_id=journal_id,
        )
    anchor.verify(current, checkpoint_at_sequence=proof)
    anchor.advance(current, checkpoint_at_sequence=proof)
    return current
