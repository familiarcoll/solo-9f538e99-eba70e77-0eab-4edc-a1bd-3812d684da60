"""Optional on-disk persistence of drain rounds and PV hand-backs.

The cluster is the source of truth for the cordon and for which pods exist.
What the app must not lose across a restart is the *decision record*: which
node was cordoned, which round it belongs to, which pods were already offered
for eviction, and which volume hand-backs were reviewed.  Without that record
an operator who restarts the page mid-drain would have no way to resume and
review what already happened.

Set ``DRAIN_STATE_FILE`` to enable persistence.  Writes are atomic
(temp file + replace) and best effort: a persistence failure never blocks a
drain, because the cluster state is authoritative either way.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from .models import (
    ClaimRef,
    DrainPhase,
    PodBudget,
    PodState,
    PodStatus,
    PVCInfo,
    PVInfo,
    RebindAttempt,
    RebindCheck,
    RebindState,
    Round,
    parse_quantity,
)


def round_to_dict(rnd: Round) -> dict:
    return {
        "node": rnd.node,
        "round_id": rnd.round_id,
        "phase": rnd.phase.value,
        "offline": rnd.offline,
        "offline_reason": rnd.offline_reason,
        "offline_at": rnd.offline_at,
        "message": rnd.message,
        "resumed_from": rnd.resumed_from,
        "created_at": rnd.created_at,
        "updated_at": rnd.updated_at,
        "attempted_names": sorted(rnd.attempted_names),
        "pods": [
            {
                "name": pod.name,
                "namespace": pod.namespace,
                "uid": pod.uid,
                "node": pod.node,
                "state": pod.state.value,
                "message": pod.message,
                "exempt_reason": pod.exempt_reason,
                "budgets": [budget.__dict__ for budget in pod.budgets],
            }
            for pod in rnd.pods.values()
        ],
    }


def round_from_dict(data: dict) -> Round:
    pods: dict[str, PodStatus] = {}
    for item in data.get("pods", []):
        pods[item["uid"]] = PodStatus(
            name=item["name"],
            namespace=item["namespace"],
            uid=item["uid"],
            node=item["node"],
            state=PodState(item["state"]),
            message=item.get("message", ""),
            exempt_reason=item.get("exempt_reason"),
            budgets=[PodBudget(**budget) for budget in item.get("budgets", [])],
        )
    return Round(
        node=data["node"],
        round_id=data["round_id"],
        pods=pods,
        attempted_names=set(data.get("attempted_names", [])),
        phase=DrainPhase(data["phase"]),
        offline=bool(data.get("offline", False)),
        offline_reason=data.get("offline_reason", ""),
        offline_at=data.get("offline_at"),
        message=data.get("message", ""),
        resumed_from=data.get("resumed_from"),
        created_at=data.get("created_at", ""),
        updated_at=data.get("updated_at", ""),
    )


class RoundStore:
    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)

    @classmethod
    def from_env(cls) -> "RoundStore | None":
        path = os.environ.get("DRAIN_STATE_FILE")
        return cls(path) if path else None

    def load(self) -> dict[str, Round]:
        rounds: dict[str, Round] = {}
        for item in self._read().get("rounds", []):
            try:
                rnd = round_from_dict(item)
            except (KeyError, ValueError):
                continue
            # A round marked busy was interrupted mid-request; it can never
            # still be busy in this new process.
            rnd.busy = False
            rounds[rnd.round_id] = rnd
        return rounds

    def save(self, rounds: dict[str, Round]) -> None:
        self._write(
            {
                **self._read(),
                "version": 1,
                "rounds": [round_to_dict(r) for r in rounds.values()],
            }
        )
    # -- generic file access ----------------------------------------------
    def _read(self) -> dict:
        try:
            raw = self.path.read_text()
        except FileNotFoundError:
            return {}
        except OSError:
            return {}
        try:
            data = json.loads(raw)
        except ValueError:
            return {}
        return data if isinstance(data, dict) else {}

    def _write(self, payload: dict) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".state-")
            with os.fdopen(fd, "w") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=1)
            os.replace(tmp, self.path)
        except OSError:
            # Persistence is a convenience; the cluster remains authoritative.
            pass


def _claim_ref_to_dict(ref: ClaimRef | None) -> dict | None:
    if ref is None:
        return None
    return {"namespace": ref.namespace, "name": ref.name, "uid": ref.uid}


def _claim_ref_from_dict(data: dict | None) -> ClaimRef | None:
    if not data:
        return None
    return ClaimRef(
        namespace=data.get("namespace", ""),
        name=data.get("name", ""),
        uid=data.get("uid", ""),
    )


def _pv_to_dict(info: PVInfo | None) -> dict | None:
    if info is None:
        return None
    return {
        "name": info.name,
        "uid": info.uid,
        "phase": info.phase,
        "reclaim_policy": info.reclaim_policy,
        "storage_class": info.storage_class,
        "volume_mode": info.volume_mode,
        "capacity": info.capacity,
        "access_modes": list(info.access_modes),
        "claim_ref": _claim_ref_to_dict(info.claim_ref),
        "resource_version": info.resource_version,
        "source": info.source,
        "message": info.message,
    }


def _pv_from_dict(data: dict | None) -> PVInfo | None:
    if not data:
        return None
    return PVInfo(
        name=data.get("name", ""),
        uid=data.get("uid", ""),
        phase=data.get("phase", ""),
        reclaim_policy=data.get("reclaim_policy", ""),
        storage_class=data.get("storage_class", ""),
        volume_mode=data.get("volume_mode", ""),
        capacity=data.get("capacity", ""),
        capacity_bytes=parse_quantity(data.get("capacity", "")),
        access_modes=list(data.get("access_modes") or []),
        claim_ref=_claim_ref_from_dict(data.get("claim_ref")),
        resource_version=data.get("resource_version", ""),
        source=data.get("source", ""),
        message=data.get("message", ""),
    )


def _pvc_to_dict(info: PVCInfo | None) -> dict | None:
    if info is None:
        return None
    return {
        "name": info.name,
        "namespace": info.namespace,
        "uid": info.uid,
        "phase": info.phase,
        "storage_class": info.storage_class,
        "volume_mode": info.volume_mode,
        "volume_name": info.volume_name,
        "requested": info.requested,
        "access_modes": list(info.access_modes),
        "resource_version": info.resource_version,
    }


def _pvc_from_dict(data: dict | None) -> PVCInfo | None:
    if not data:
        return None
    return PVCInfo(
        name=data.get("name", ""),
        namespace=data.get("namespace", ""),
        uid=data.get("uid", ""),
        phase=data.get("phase", ""),
        storage_class=data.get("storage_class", ""),
        volume_mode=data.get("volume_mode", ""),
        volume_name=data.get("volume_name", ""),
        requested=data.get("requested", ""),
        requested_bytes=parse_quantity(data.get("requested", "")),
        access_modes=list(data.get("access_modes") or []),
        resource_version=data.get("resource_version", ""),
    )


def attempt_to_dict(attempt: RebindAttempt) -> dict:
    return {
        "attempt_id": attempt.attempt_id,
        "pv_name": attempt.pv_name,
        "namespace": attempt.namespace,
        "pvc_name": attempt.pvc_name,
        "pv_uid": attempt.pv_uid,
        "old_claim": _claim_ref_to_dict(attempt.old_claim),
        "target_uid": attempt.target_uid,
        "checks": [check.__dict__ for check in attempt.checks],
        "state": attempt.state.value,
        "message": attempt.message,
        "pv_snapshot": _pv_to_dict(attempt.pv_snapshot),
        "pvc_snapshot": _pvc_to_dict(attempt.pvc_snapshot),
        "patched_at": attempt.patched_at,
        "created_at": attempt.created_at,
        "updated_at": attempt.updated_at,
    }


def attempt_from_dict(data: dict) -> RebindAttempt:
    return RebindAttempt(
        attempt_id=data["attempt_id"],
        pv_name=data["pv_name"],
        namespace=data["namespace"],
        pvc_name=data["pvc_name"],
        pv_uid=data.get("pv_uid", ""),
        old_claim=_claim_ref_from_dict(data.get("old_claim")),
        target_uid=data.get("target_uid", ""),
        checks=[RebindCheck(**check) for check in data.get("checks", [])],
        state=RebindState(data.get("state", RebindState.BLOCKED.value)),
        message=data.get("message", ""),
        pv_snapshot=_pv_from_dict(data.get("pv_snapshot")),
        pvc_snapshot=_pvc_from_dict(data.get("pvc_snapshot")),
        patched_at=data.get("patched_at"),
        created_at=data.get("created_at", ""),
        updated_at=data.get("updated_at", ""),
    )


class RebindStore:
    """The reviewed hand-backs, stored next to the rounds when enabled."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)

    @classmethod
    def from_env(cls) -> "RebindStore | None":
        path = os.environ.get("DRAIN_STATE_FILE")
        return cls(path) if path else None

    def _read(self) -> dict:
        try:
            data = json.loads(self.path.read_text())
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def load(self) -> dict[str, RebindAttempt]:
        attempts: dict[str, RebindAttempt] = {}
        for item in self._read().get("rebinds", []):
            try:
                attempt = attempt_from_dict(item)
            except (KeyError, ValueError):
                continue
            attempts[attempt.attempt_id] = attempt
        return attempts

    def save(self, attempts: dict[str, RebindAttempt]) -> None:
        payload = {
            **self._read(),
            "version": 1,
            "rebinds": [attempt_to_dict(a) for a in attempts.values()],
        }
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".state-")
            with os.fdopen(fd, "w") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=1)
            os.replace(tmp, self.path)
        except OSError:
            pass
