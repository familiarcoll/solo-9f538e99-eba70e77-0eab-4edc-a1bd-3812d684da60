"""Hand a retained PersistentVolume back to a rebuilt StatefulSet claim.

The operator types the volume name and the namespace/name of the new claim.
The page reads the volume and the claim through the Kubernetes API and shows
the identities involved: the volume UID, the current ``claimRef`` UID, the old
claim and the new claim's UID.  Nothing is written until the operator confirms
that view.

What is allowed is deliberately narrow:

* the volume must use ``Retain`` and be ``Released`` — i.e. its old claim is
  gone, so the volume is parked and cannot be handed on by the binder;
* the old claim must really be deleted (an existing old claim, or one that is
  still the volume's real owner, blocks the hand-back);
* there must be no StorageClass and the volume must be ``Filesystem``;
* capacity and access modes must satisfy the new claim.

Confirmation re-reads the volume and the claim.  If either UID changed, if the
old ownership changed, or if the conditional update (resourceVersion) loses a
race, the attempt stops and the page asks for a fresh review.  Only a fully
verified attempt writes ``spec.claimRef``, and it writes the rest of the
volume back untouched.

After a successful write the page reports "待绑定" until a fresh read shows the
PV and *that* claim both ``Bound`` and pointing at each other; then it reports
"已绑定".  A claim that vanished, or an API failure, is reported as such.
"""

from __future__ import annotations

import threading
import uuid
from datetime import datetime, timezone

from .kube import KubeClient, KubeError, UpdateConflict
from .models import (
    PVCInfo,
    PVInfo,
    RebindAttempt,
    RebindCheck,
    RebindState,
)

MAX_ATTEMPTS = 200

ACCESS_LABEL = {
    "ReadWriteOnce": "RWO",
    "ReadOnlyMany": "ROX",
    "ReadWriteMany": "RWX",
    "ReadWriteOncePod": "RWOP",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _modes(modes: list[str]) -> str:
    return "、".join(ACCESS_LABEL.get(mode, mode) for mode in modes) or "（未声明）"


def _capacity_text(info: PVInfo | PVCInfo) -> str:
    value = info.capacity if isinstance(info, PVInfo) else info.requested
    return value or "未声明"


class RebindError(RuntimeError):
    pass


class RebindManager:
    """Holds the attempts and the rules about when a hand-back may happen."""

    def __init__(self, kube: KubeClient, store=None):
        self.kube = kube
        self.store = store
        self._attempts: dict[str, RebindAttempt] = {}
        self._lock = threading.RLock()
        if store is not None:
            try:
                self._attempts = store.load()
            except Exception:
                self._attempts = {}

    def _persist(self) -> None:
        """Save the attempts.  Must be called with the lock held."""
        if self.store is not None:
            try:
                self.store.save(self._attempts)
            except Exception:
                pass

    # -- queries -----------------------------------------------------------
    def list_attempts(self) -> list[RebindAttempt]:
        with self._lock:
            return sorted(
                self._attempts.values(), key=lambda a: a.created_at, reverse=True
            )

    def get(self, attempt_id: str) -> RebindAttempt | None:
        with self._lock:
            return self._attempts.get(attempt_id)

    def volumes(self) -> list[PVInfo]:
        return self.kube.list_volumes()

    def claims(self) -> list[PVCInfo]:
        return self.kube.list_claims()

    def _require(self, attempt_id: str) -> RebindAttempt:
        attempt = self.get(attempt_id)
        if attempt is None:
            raise RebindError(f"交接记录 {attempt_id} 不存在")
        return attempt

    # -- review ------------------------------------------------------------
    def review(self, pv_name: str, namespace: str, pvc_name: str) -> RebindAttempt:
        """Read both objects and build a checklist.  Never writes."""
        pv_name = (pv_name or "").strip()
        namespace = (namespace or "").strip()
        pvc_name = (pvc_name or "").strip()
        if not pv_name or not namespace or not pvc_name:
            raise RebindError("需要填写 PersistentVolume 名称、PVC 命名空间和名称")

        pv = self.kube.get_volume(pv_name)
        pvc = self.kube.get_claim(namespace, pvc_name)
        attempt = RebindAttempt(
            attempt_id=uuid.uuid4().hex[:12],
            pv_name=pv_name,
            namespace=namespace,
            pvc_name=pvc_name,
            pv_snapshot=pv,
            pvc_snapshot=pvc,
            live_pv=pv,
            live_pvc=pvc,
            created_at=_now(),
            updated_at=_now(),
        )
        self._evaluate(attempt, pv, pvc, old_claim_check=True)
        self._record(attempt)
        return attempt

    def _evaluate(
        self,
        attempt: RebindAttempt,
        pv: PVInfo | None,
        pvc: PVCInfo | None,
        *,
        old_claim_check: bool,
    ) -> None:
        """Fill in the attempt from one consistent review of both objects.

        ``attempt.pv_uid`` / ``attempt.target_uid`` are the identities the
        operator saw when the hand-back was reviewed.  They are recorded on
        the first evaluation and compared — not overwritten — on later ones,
        so a rebuilt object surfaces as STALE instead of being accepted.
        """
        checks: list[RebindCheck] = []
        recorded_pv_uid = attempt.pv_uid
        recorded_target_uid = attempt.target_uid

        def add(key: str, label: str, ok: bool, detail: str = "") -> None:
            checks.append(RebindCheck(key=key, label=label, ok=ok, detail=detail))

        # -- the volume -----------------------------------------------------
        if pv is None:
            add("pv_exists", "卷存在", False, f"PersistentVolume {attempt.pv_name} 不存在")
            attempt.pv_uid = ""
            attempt.old_claim = None
            attempt.target_uid = pvc.uid if pvc else ""
            attempt.checks = checks
            attempt.state = RebindState.BLOCKED
            attempt.message = f"PersistentVolume {attempt.pv_name} 不存在。"
            return
        add("pv_exists", "卷存在", True, f"UID {pv.short_uid}")

        attempt.pv_uid = recorded_pv_uid or pv.uid
        attempt.old_claim = pv.claim_ref
        old_claim_display = pv.claim_ref.display if pv.claim_ref else "（无引用）"

        add(
            "retain",
            "回收策略为 Retain",
            pv.eligible_reclaim,
            f"当前为 {pv.reclaim_policy or '未设置'}",
        )
        add(
            "released",
            "卷状态为 Released",
            pv.released,
            f"当前为 {pv.phase or '未知'}"
            + (f"（{pv.message}）" if pv.message and not pv.released else ""),
        )
        add(
            "no_storage_class",
            "无 StorageClass",
            not pv.has_storage_class,
            f"当前为 {pv.storage_class}" if pv.has_storage_class else "未绑定 StorageClass",
        )
        add(
            "filesystem",
            "卷模式为 Filesystem",
            pv.filesystem,
            pv.volume_mode or "Filesystem",
        )

        # -- the old claim --------------------------------------------------
        # Identity is the UID, not the name.  A rebuilt StatefulSet normally
        # re-creates the claim under the *same* name; the volume's claimRef
        # still names the old object, so "the name resolves to something" must
        # not be mistaken for "the old claim was never deleted".
        ref = pv.claim_ref
        if not old_claim_check:
            pass
        elif ref is None or not ref.namespace:
            # Released is normally reached with a claimRef still naming the
            # deleted claim.  Without one there is no evidence that an old
            # claim was deleted, so this is not a hand-back we can verify.
            add(
                "old_claim_deleted",
                "原 PVC 已删除",
                False,
                "卷上没有 claimRef，无法确认原 PVC 已删除",
            )
        else:
            try:
                old_live = self.kube.get_claim(ref.namespace, ref.name)
            except KubeError as exc:
                add("old_claim_deleted", "原 PVC 已删除", False, str(exc))
            else:
                if old_live is None:
                    add(
                        "old_claim_deleted",
                        "原 PVC 已删除",
                        True,
                        f"原 PVC {ref.display}（UID {ref.short_uid}）已不存在",
                    )
                elif ref.uid and old_live.uid != ref.uid:
                    add(
                        "old_claim_deleted",
                        "原 PVC 已删除",
                        True,
                        f"原 PVC {ref.display}（UID {ref.short_uid}）已删除；"
                        f"同名对象是新申请（UID {old_live.short_uid}）",
                    )
                else:
                    add(
                        "old_claim_deleted",
                        "原 PVC 已删除",
                        False,
                        f"原 PVC {ref.display}（UID {ref.short_uid}）仍存在"
                        f"（{old_live.phase or '未知'}），请先删除原申请",
                    )

        # "Already the owner?" is decided against the live target object: on a
        # first review ``attempt.target_uid`` is not recorded yet.
        target_uid_for_check = pvc.uid if pvc is not None else attempt.target_uid
        target_is_current = (
            ref is not None
            and ref.namespace == attempt.namespace
            and ref.name == attempt.pvc_name
            and (not ref.uid or ref.uid == target_uid_for_check)
        )
        if target_is_current:
            add(
                "target_is_not_old",
                "目标不是当前归属",
                False,
                "卷的 claimRef 已经指向这个目标，无需再次交接",
            )
        else:
            add(
                "target_is_not_old",
                "目标不是当前归属",
                True,
                f"当前归属 {old_claim_display}",
            )

        # -- the new claim --------------------------------------------------
        if pvc is None:
            add(
                "pvc_exists",
                "目标 PVC 存在",
                False,
                f"PVC {attempt.target_display} 不存在",
            )
            attempt.target_uid = ""
            attempt.checks = checks
            attempt.state = RebindState.BLOCKED
            attempt.message = (
                f"PVC {attempt.target_display} 不存在；请先创建（可与原申请同名）"
                f"并指定 volumeName: {attempt.pv_name}。"
            )
            return
        add("pvc_exists", "目标 PVC 存在", True, f"UID {pvc.short_uid}")
        attempt.target_uid = recorded_target_uid or pvc.uid

        # The rebuilt claim belongs where the deleted one lived.  If the
        # volume carries no usable claimRef there is nothing to compare with.
        original_namespace = ref.namespace if ref is not None else ""
        add(
            "pvc_namespace",
            "目标在原命名空间",
            not original_namespace or pvc.namespace == original_namespace,
            (
                f"原申请在 {original_namespace}，目标在 {pvc.namespace}"
                if original_namespace
                else "卷上没有原申请命名空间记录"
            ),
        )
        add("pvc_pending", "目标状态为 Pending", pvc.pending, f"当前为 {pvc.phase or '未知'}")
        add(
            "pvc_volume_name",
            "目标指定了该卷",
            pvc.volume_name == attempt.pv_name,
            f"volumeName 为 {pvc.volume_name or '（未设置）'}",
        )
        add(
            "pvc_no_storage_class",
            "目标无 StorageClass",
            not pvc.storage_class,
            f"当前为 {pvc.storage_class}" if pvc.storage_class else "未声明 StorageClass",
        )
        add(
            "pvc_filesystem",
            "目标卷模式为 Filesystem",
            pvc.filesystem,
            pvc.volume_mode or "Filesystem",
        )

        # -- capacity and access modes --------------------------------------
        fits_capacity = (
            pv.capacity_bytes is not None
            and pvc.requested_bytes is not None
            and pvc.requested_bytes <= pv.capacity_bytes
        )
        add(
            "capacity",
            "容量满足申请",
            fits_capacity,
            f"卷 {_capacity_text(pv)} / 申请 {_capacity_text(pvc)}"
            + (
                ""
                if pv.capacity_bytes is not None and pvc.requested_bytes is not None
                else "（数量无法解析，不能确认）"
            ),
        )
        missing = [mode for mode in pvc.access_modes if mode not in pv.access_modes]
        add(
            "access_modes",
            "访问模式满足申请",
            bool(pvc.access_modes) and not missing,
            f"卷 {_modes(pv.access_modes)} / 申请 {_modes(pvc.access_modes)}"
            + (f"；卷不支持 {_modes(missing)}" if missing else ""),
        )

        # -- identity snapshot ----------------------------------------------
        attempt.checks = checks
        if recorded_pv_uid and pv.uid != recorded_pv_uid:
            attempt.state = RebindState.STALE
            attempt.message = (
                f"卷 UID 已变化（{recorded_pv_uid[:8]} → {pv.short_uid}），请重新核对。"
            )
            return
        if recorded_target_uid and pvc.uid != recorded_target_uid:
            attempt.state = RebindState.STALE
            attempt.message = (
                f"目标 PVC UID 已变化（{recorded_target_uid[:8]} → {pvc.short_uid}），"
                "请重新核对。"
            )
            return
        if all(check.ok for check in checks):
            attempt.state = RebindState.READY
            attempt.message = (
                f"校验通过：可将 {pv.name} 交给 {attempt.target_display}"
                f"（目标 UID {pvc.short_uid}）。"
            )
        else:
            attempt.state = RebindState.BLOCKED
            failed = [check.label for check in checks if not check.ok]
            attempt.message = "校验未通过：" + "；".join(failed) + "。"

    # -- confirmation ------------------------------------------------------
    def confirm(self, attempt_id: str) -> RebindAttempt:
        """Re-read, re-verify, then write the new claimRef in one update."""
        attempt = self._require(attempt_id)
        with self._lock:
            if attempt.patched:
                raise RebindError("这次交接已经写入过，请重新核对再操作")
            pv_uid = attempt.pv_uid
            target_uid = attempt.target_uid
            namespace = attempt.namespace
            pvc_name = attempt.pvc_name
            pv_name = attempt.pv_name
            old_claim = attempt.old_claim

        if attempt.state is not RebindState.READY:
            raise RebindError(
                "这次交接的校验未通过，请重新核对后再确认（" + attempt.message + "）"
            )
        if not pv_uid or not target_uid:
            raise RebindError("交接记录缺少对象 UID，请重新核对")

        # -- fresh read -----------------------------------------------------
        pv = self.kube.get_volume(pv_name)
        pvc = self.kube.get_claim(namespace, pvc_name)
        attempt.live_pv = pv
        attempt.live_pvc = pvc
        attempt.updated_at = _now()

        if pv is None:
            return self._stop(
                attempt,
                RebindState.TARGET_GONE,
                f"PersistentVolume {pv_name} 已不存在，请重新核对。",
            )
        if pv.uid != pv_uid:
            return self._stop(
                attempt,
                RebindState.STALE,
                f"卷 UID 已变化（{pv_uid[:8]} → {pv.short_uid}），"
                "原卷可能已被删除重建，请重新核对。",
            )
        if pvc is None:
            return self._stop(
                attempt,
                RebindState.TARGET_GONE,
                f"目标 PVC {namespace}/{pvc_name} 已消失，请重新核对。",
            )
        if pvc.uid != target_uid:
            return self._stop(
                attempt,
                RebindState.STALE,
                f"目标 PVC UID 已变化（{target_uid[:8]} → {pvc.short_uid}），"
                "请重新核对。",
            )

        current_claim = pv.claim_ref
        if old_claim is None:
            ownership_changed = current_claim is not None
        else:
            ownership_changed = current_claim is None or (
                current_claim.namespace,
                current_claim.name,
                current_claim.uid,
            ) != (old_claim.namespace, old_claim.name, old_claim.uid)
        if ownership_changed:
            return self._stop(
                attempt,
                RebindState.STALE,
                f"卷的归属已变化（原 {attempt.old_claim_display}，"
                f"现 {current_claim.display if current_claim else '（无引用）'}），"
                "请重新核对。",
            )

        # Full re-validation against freshly read objects.  The old claim was
        # checked during review; the recorded ownership above is what must
        # still hold, so the old-claim lookup is skipped here.
        self._evaluate(attempt, pv, pvc, old_claim_check=False)
        if attempt.state is not RebindState.READY:
            return attempt

        # -- one conditional update ----------------------------------------
        try:
            updated = self.kube.bind_volume(
                pv_name,
                expected_pv_uid=pv_uid,
                expected_resource_version=pv.resource_version,
                claim_namespace=namespace,
                claim_name=pvc_name,
                claim_uid=target_uid,
            )
        except UpdateConflict as exc:
            return self._stop(
                attempt,
                RebindState.CONFLICT,
                f"条件更新发生冲突：{exc}。请重新核对。",
            )
        except KubeError as exc:
            return self._stop(attempt, RebindState.ERROR, f"写入失败：{exc}")

        attempt.live_pv = updated
        attempt.live_pvc = pvc
        attempt.patched_at = _now()
        attempt.state = RebindState.PENDING
        attempt.message = (
            f"已把 claimRef 改为 {namespace}/{pvc_name}（UID {target_uid[:8]}）；"
            "等待控制器完成绑定。"
        )
        attempt.updated_at = _now()
        with self._lock:
            self._persist()
        # Immediately reflect what the cluster says (usually "待绑定").
        return self._evaluate_bound(attempt, updated, pvc)

    def _stop(self, attempt: RebindAttempt, state: RebindState, message: str) -> RebindAttempt:
        with self._lock:
            attempt.state = state
            attempt.message = message
            attempt.updated_at = _now()
            self._persist()
        return attempt

    def _record(self, attempt: RebindAttempt) -> None:
        with self._lock:
            self._attempts[attempt.attempt_id] = attempt
            if len(self._attempts) > MAX_ATTEMPTS:
                for old in self.list_attempts()[MAX_ATTEMPTS:]:
                    self._attempts.pop(old.attempt_id, None)
            self._persist()

    # -- reflection --------------------------------------------------------
    def observe(self, attempt_id: str) -> RebindAttempt | None:
        """Re-read the PV and target PVC and update the displayed state.

        Never writes to the cluster.  Only an attempt that already carried the
        new claimRef is re-evaluated for binding; an unconfirmed one keeps its
        review but gets fresh snapshots so a changed identity is visible.
        """
        attempt = self.get(attempt_id)
        if attempt is None:
            return None
        try:
            pv = self.kube.get_volume(attempt.pv_name)
            pvc = (
                self.kube.get_claim(attempt.namespace, attempt.pvc_name)
                if attempt.namespace and attempt.pvc_name
                else None
            )
        except KubeError as exc:
            with self._lock:
                attempt.state = RebindState.ERROR
                attempt.message = f"回查失败：{exc}"
                attempt.updated_at = _now()
            return attempt

        with self._lock:
            attempt.live_pv = pv
            attempt.live_pvc = pvc
            attempt.updated_at = _now()

            if not attempt.patched:
                # Still under review; show fresh objects, keep the verdict so
                # the operator can see it is outdated and review again.
                if pv is None:
                    attempt.state = RebindState.TARGET_GONE
                    attempt.message = f"PersistentVolume {attempt.pv_name} 已不存在。"
                elif attempt.pv_uid and pv.uid != attempt.pv_uid:
                    attempt.state = RebindState.STALE
                    attempt.message = "卷 UID 已变化，请重新核对。"
                elif pvc is None:
                    attempt.state = RebindState.TARGET_GONE
                    attempt.message = f"目标 PVC {attempt.target_display} 已消失。"
                elif attempt.target_uid and pvc.uid != attempt.target_uid:
                    attempt.state = RebindState.STALE
                    attempt.message = "目标 PVC UID 已变化，请重新核对。"
                return attempt

            return self._evaluate_bound(attempt, pv, pvc)

    def _evaluate_bound(
        self, attempt: RebindAttempt, pv: PVInfo | None, pvc: PVCInfo | None
    ) -> RebindAttempt:
        """Report 已绑定 only when the cluster agrees on both sides."""
        if pv is None:
            attempt.state = RebindState.TARGET_GONE
            attempt.message = f"PersistentVolume {attempt.pv_name} 已消失。"
            return attempt
        if pvc is None:
            attempt.state = RebindState.TARGET_GONE
            attempt.message = f"目标 PVC {attempt.target_display} 已消失。"
            return attempt
        if pvc.uid != attempt.target_uid:
            attempt.state = RebindState.STALE
            attempt.message = (
                f"目标 PVC UID 已变化（{attempt.target_uid[:8]} → {pvc.short_uid}），"
                "请重新核对。"
            )
            return attempt

        ref = pv.claim_ref
        claim_matches = (
            ref is not None
            and ref.namespace == attempt.namespace
            and ref.name == attempt.pvc_name
            and ref.uid == attempt.target_uid
        )
        pv_bound = pv.phase == "Bound"
        pvc_bound = pvc.phase == "Bound"
        pvc_points_back = pvc.volume_name == attempt.pv_name

        if pv_bound and pvc_bound and claim_matches and pvc_points_back:
            attempt.state = RebindState.BOUND
            attempt.message = (
                f"已绑定：卷 {pv.name} 与 {attempt.target_display} 互相指向，"
                "且状态均为 Bound。"
            )
            return attempt

        attempt.state = RebindState.PENDING
        reasons: list[str] = []
        if not pv_bound:
            reasons.append(f"卷当前为 {pv.phase or '未知'}")
        if not claim_matches:
            reasons.append("卷的 claimRef 与目标 UID 不一致")
        if not pvc_bound:
            reasons.append(f"目标当前为 {pvc.phase or '未知'}")
        if not pvc_points_back:
            reasons.append(f"目标的 volumeName 为 {pvc.volume_name or '（未设置）'}")
        attempt.message = "待绑定：" + "；".join(reasons) + "。"
        return attempt
