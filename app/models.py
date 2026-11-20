"""Domain model shared by the drain manager, the web UI and the simulator."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import Enum


# -- Kubernetes quantity parsing ---------------------------------------------
#
# Only what a storage request needs: decimal (k, M, G, ...) and binary
# (Ki, Mi, Gi, ...) suffixes plus the milli suffix.  Anything else is treated
# as "cannot verify" rather than guessed at.

_QUANTITY_RE = re.compile(r"^([+-]?(?:\d+(?:\.\d*)?|\.\d+))([A-Za-z]*)$")
_QUANTITY_SUFFIX: dict[str, Decimal] = {
    "": Decimal(1),
    "m": Decimal("0.001"),
    "k": Decimal(10**3),
    "M": Decimal(10**6),
    "G": Decimal(10**9),
    "T": Decimal(10**12),
    "P": Decimal(10**15),
    "E": Decimal(10**18),
    "Ki": Decimal(2**10),
    "Mi": Decimal(2**20),
    "Gi": Decimal(2**30),
    "Ti": Decimal(2**40),
    "Pi": Decimal(2**50),
    "Ei": Decimal(2**60),
}


def parse_quantity(text: str | None) -> Decimal | None:
    """Parse a Kubernetes resource quantity (10Gi, 500M, 1.5G, 100m)."""
    if not text:
        return None
    match = _QUANTITY_RE.match(str(text).strip())
    if match is None:
        return None
    suffix = _QUANTITY_SUFFIX.get(match.group(2))
    if suffix is None:
        return None
    try:
        return Decimal(match.group(1)) * suffix
    except InvalidOperation:
        return None


class PodState(str, Enum):
    PENDING = "pending"
    TERMINATING = "terminating"
    GONE = "gone"
    BLOCKED = "blocked"
    DEFERRED = "deferred"

    @property
    def label(self) -> str:
        return {
            PodState.PENDING: "待驱逐",
            PodState.TERMINATING: "待退出",
            PodState.GONE: "已离开",
            PodState.BLOCKED: "受预算阻挡",
            PodState.DEFERRED: "留待续排",
        }[self]

    @property
    def tone(self) -> str:
        return {
            PodState.PENDING: "neutral",
            PodState.TERMINATING: "warn",
            PodState.GONE: "ok",
            PodState.BLOCKED: "danger",
            PodState.DEFERRED: "info",
        }[self]


class DrainPhase(str, Enum):
    RUNNING = "running"
    INTERRUPTED = "interrupted"
    COMPLETE = "complete"

    @property
    def label(self) -> str:
        return {
            DrainPhase.RUNNING: "排空中",
            DrainPhase.INTERRUPTED: "已中断",
            DrainPhase.COMPLETE: "已确认可下线",
        }[self]


@dataclass
class Pod:
    name: str
    namespace: str
    uid: str
    node: str
    phase: str = ""
    terminating: bool = False
    daemonset: bool = False
    static: bool = False
    owner_kind: str = ""
    labels: dict[str, str] = field(default_factory=dict)
    deletion_timestamp: str | None = None

    @property
    def exempt_reason(self) -> str | None:
        """Pods a node drain must leave in place.

        DaemonSet pods mirror the node itself, static/mirror pods are owned by
        the kubelet, and pods that already reached a terminal phase cannot be
        rescheduled anyway.  None of them may be evicted or keep a drained node
        from going offline.
        """
        if self.daemonset:
            return "DaemonSet"
        if self.static:
            return "静态 Pod"
        if self.phase in ("Succeeded", "Failed"):
            return "已结束"
        return None

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def is_normal(self) -> bool:
        return self.exempt_reason is None


@dataclass
class PodBudget:
    name: str
    namespace: str
    allowed: int
    healthy: int
    desired: int
    expected: int
    stale: bool = False

    @property
    def summary(self) -> str:
        text = (
            f"允许中断 {self.allowed}，健康 {self.healthy}/{self.desired}，"
            f"共 {self.expected} 个"
        )
        return text + ("（状态待同步）" if self.stale else "")


@dataclass
class NodeInfo:
    name: str
    unschedulable: bool
    ready: bool
    pod_count: int = 0


# -- persistent volume hand-back ---------------------------------------------


class RebindState(str, Enum):
    """Where a PV hand-back stands.

    ``BLOCKED`` and ``READY`` belong to the review step; everything from
    ``PENDING`` on is decided by a fresh read of the PV and the target PVC.
    """

    BLOCKED = "blocked"
    READY = "ready"
    STALE = "stale"
    CONFLICT = "conflict"
    PENDING = "pending"
    BOUND = "bound"
    TARGET_GONE = "target_gone"
    ERROR = "error"

    @property
    def label(self) -> str:
        return {
            RebindState.BLOCKED: "校验未通过",
            RebindState.READY: "可交接",
            RebindState.STALE: "需要重新核对",
            RebindState.CONFLICT: "条件更新冲突",
            RebindState.PENDING: "待绑定",
            RebindState.BOUND: "已绑定",
            RebindState.TARGET_GONE: "目标已消失",
            RebindState.ERROR: "接口失败",
        }[self]

    @property
    def tone(self) -> str:
        return {
            RebindState.BLOCKED: "danger",
            RebindState.READY: "info",
            RebindState.STALE: "warn",
            RebindState.CONFLICT: "danger",
            RebindState.PENDING: "warn",
            RebindState.BOUND: "ok",
            RebindState.TARGET_GONE: "danger",
            RebindState.ERROR: "danger",
        }[self]


@dataclass
class ClaimRef:
    """The claim reference recorded on a PersistentVolume."""

    namespace: str
    name: str
    uid: str = ""

    @property
    def display(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def short_uid(self) -> str:
        return self.uid[:8] if self.uid else "（无）"


@dataclass
class PVInfo:
    """Read-only snapshot of a PersistentVolume, shaped for the review page."""

    name: str
    uid: str
    phase: str = ""
    reclaim_policy: str = ""
    storage_class: str = ""
    volume_mode: str = ""
    capacity: str = ""
    capacity_bytes: int | None = None
    access_modes: list[str] = field(default_factory=list)
    claim_ref: ClaimRef | None = None
    resource_version: str = ""
    source: str = ""
    message: str = ""

    @property
    def short_uid(self) -> str:
        return self.uid[:8]

    @property
    def filesystem(self) -> bool:
        return self.volume_mode in ("", "Filesystem")

    @property
    def has_storage_class(self) -> bool:
        return bool(self.storage_class)

    @property
    def eligible_reclaim(self) -> bool:
        return self.reclaim_policy == "Retain"

    @property
    def released(self) -> bool:
        return self.phase == "Released"

    @property
    def capacity_text(self) -> str:
        return self.capacity or "未知"


@dataclass
class PVCInfo:
    """Read-only snapshot of a PersistentVolumeClaim."""

    name: str
    namespace: str
    uid: str
    phase: str = ""
    storage_class: str = ""
    volume_mode: str = ""
    volume_name: str = ""
    requested: str = ""
    requested_bytes: int | None = None
    access_modes: list[str] = field(default_factory=list)
    resource_version: str = ""
    terminating: bool = False

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def short_uid(self) -> str:
        return self.uid[:8]

    @property
    def filesystem(self) -> bool:
        return self.volume_mode in ("", "Filesystem")

    @property
    def pending(self) -> bool:
        return self.phase == "Pending"


@dataclass
class RebindCheck:
    """One line of the preflight checklist."""

    key: str
    label: str
    ok: bool
    detail: str = ""


@dataclass
class RebindAttempt:
    """A reviewed hand-back of one volume to one claim.

    The attempt keeps the identity snapshot taken when the operator reviewed
    it.  Confirmation re-reads the cluster and refuses to write when any of
    those identities changed, so a stale page can never move a volume that
    now belongs to someone else.
    """

    attempt_id: str
    pv_name: str
    namespace: str
    pvc_name: str
    pv_uid: str = ""
    old_claim: ClaimRef | None = None
    target_uid: str = ""
    checks: list[RebindCheck] = field(default_factory=list)
    state: RebindState = RebindState.BLOCKED
    message: str = ""
    pv_snapshot: PVInfo | None = None
    pvc_snapshot: PVCInfo | None = None
    live_pv: PVInfo | None = None
    live_pvc: PVCInfo | None = None
    patched_at: str | None = None
    created_at: str = ""
    updated_at: str = ""

    @property
    def pv(self) -> PVInfo | None:
        return self.live_pv or self.pv_snapshot

    @property
    def pvc(self) -> PVCInfo | None:
        return self.live_pvc or self.pvc_snapshot

    @property
    def checks_passed(self) -> bool:
        return bool(self.checks) and all(check.ok for check in self.checks)

    @property
    def failed_checks(self) -> list[RebindCheck]:
        return [check for check in self.checks if not check.ok]

    @property
    def patched(self) -> bool:
        return self.patched_at is not None

    @property
    def can_confirm(self) -> bool:
        return self.state is RebindState.READY and not self.patched

    @property
    def old_claim_display(self) -> str:
        return self.old_claim.display if self.old_claim else "（无引用）"

    @property
    def target_display(self) -> str:
        return f"{self.namespace}/{self.pvc_name}"


@dataclass
class PodStatus:
    """Live status of one Pod object (identified by UID) in a drain round."""

    name: str
    namespace: str
    uid: str
    node: str
    state: PodState = PodState.PENDING
    message: str = ""
    exempt_reason: str | None = None
    budgets: list[PodBudget] = field(default_factory=list)
    replacement_of: str | None = None

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def display_name(self) -> str:
        return f"{self.namespace}/{self.name}"

    @property
    def short_uid(self) -> str:
        return self.uid[:8]

    @property
    def waiting_exit(self) -> bool:
        """Eviction granted (or deletion started) but the pod object remains."""
        return self.state is PodState.TERMINATING


@dataclass
class Round:
    """One drain operation for one node.

    Only the cordon, the snapshot and the decisions are kept between requests
    (and, when ``DRAIN_STATE_FILE`` is set, between processes).  Pod existence
    is always re-read from the cluster, so neither an interruption nor a
    restart can leave the page reporting stale pods.
    """

    node: str
    round_id: str
    pods: dict[str, PodStatus] = field(default_factory=dict)
    attempted_names: set[str] = field(default_factory=set)
    phase: DrainPhase = DrainPhase.RUNNING
    busy: bool = False
    offline: bool = False
    offline_reason: str = ""
    offline_at: str | None = None
    message: str = ""
    resumed_from: str | None = None
    created_at: str = ""
    updated_at: str = ""

    # -- views used by the templates --------------------------------------
    @property
    def evictable(self) -> list[PodStatus]:
        return sorted(
            (p for p in self.pods.values() if not p.exempt_reason),
            key=lambda p: (p.state is PodState.GONE, p.namespace, p.name),
        )

    @property
    def exempt(self) -> list[PodStatus]:
        return sorted(
            (p for p in self.pods.values() if p.exempt_reason),
            key=lambda p: (p.exempt_reason, p.namespace, p.name),
        )

    def by_state(self, state: PodState) -> list[PodStatus]:
        return [p for p in self.evictable if p.state is state]

    @property
    def blocked(self) -> list[PodStatus]:
        return self.by_state(PodState.BLOCKED)

    @property
    def deferred(self) -> list[PodStatus]:
        return self.by_state(PodState.DEFERRED)

    @property
    def waiting_exit(self) -> list[PodStatus]:
        return self.by_state(PodState.TERMINATING)

    @property
    def budgets(self) -> list[PodBudget]:
        seen: dict[tuple[str, str], PodBudget] = {}
        for status in self.evictable:
            for budget in status.budgets:
                seen.setdefault((budget.namespace, budget.name), budget)
        return sorted(seen.values(), key=lambda b: (b.namespace, b.name))

    @property
    def can_interrupt(self) -> bool:
        return self.phase is DrainPhase.RUNNING and not self.busy

    @property
    def is_offline_ready(self) -> bool:
        return self.phase is DrainPhase.COMPLETE and self.offline

    @property
    def can_resume(self) -> bool:
        # Resume is also the retry path after a budget recovers, so it is
        # offered whenever the round is not busy.
        return not self.busy

    @property
    def can_run(self) -> bool:
        return self.phase is DrainPhase.RUNNING and not self.busy

    @property
    def has_work_left(self) -> bool:
        return bool(self.blocked or self.deferred or self.waiting_exit)

    @property
    def counts(self) -> dict[str, int]:
        return {
            "total": len(self.evictable),
            "pending": len(self.by_state(PodState.PENDING)),
            "waiting": len(self.waiting_exit),
            "gone": len(self.by_state(PodState.GONE)),
            "blocked": len(self.blocked),
            "deferred": len(self.deferred),
            "exempt": len(self.exempt),
        }
