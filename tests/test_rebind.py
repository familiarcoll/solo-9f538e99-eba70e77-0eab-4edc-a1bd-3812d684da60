"""Behavioural tests for handing a retained volume back to a rebuilt claim."""

from __future__ import annotations

from app.kube import UpdateConflict
from app.models import RebindState
from app.rebind import RebindError


PV = "pv-cache-data"
NS = "shop"
PVC = "data-cache-0"


def checks_of(attempt) -> dict[str, bool]:
    return {check.key: check.ok for check in attempt.checks}


def test_seed_has_one_retained_volume_and_two_candidates(rebinder):
    volumes = rebinder.volumes()
    assert len(volumes) == 1
    volume = volumes[0]
    assert volume.name == PV
    assert volume.phase == "Released"
    assert volume.reclaim_policy == "Retain"
    assert volume.storage_class == ""
    assert volume.volume_mode == "Filesystem"
    assert volume.claim_ref is not None
    assert volume.claim_ref.display == "shop/data-cache-0"
    assert volume.claim_ref.uid

    claims = {(c.namespace, c.name): c for c in rebinder.claims()}
    assert set(claims) == {("shop", "data-cache-0"), ("other", "data-cache-0")}
    assert all(c.pending and c.volume_name == PV for c in claims.values())


def test_review_reads_identities_and_passes_for_the_right_claim(rebinder):
    attempt = rebinder.review(PV, NS, PVC)

    assert attempt.state is RebindState.READY
    assert attempt.pv_uid
    assert attempt.old_claim is not None and attempt.old_claim.uid
    assert attempt.target_uid
    assert attempt.target_uid != attempt.old_claim.uid, "rebuilt claim is a new object"
    assert all(check.ok for check in attempt.checks)
    # A review never writes: the volume still points at the old claim.
    volume = rebinder.kube.get_volume(PV)
    assert volume.phase == "Released"
    assert volume.claim_ref.uid == attempt.old_claim.uid


def test_review_rejects_wrong_namespace_capacity_and_access_mode(rebinder):
    attempt = rebinder.review(PV, "other", PVC)

    assert attempt.state is RebindState.BLOCKED
    checks = checks_of(attempt)
    assert checks["pvc_namespace"] is False
    assert checks["capacity"] is False
    assert checks["access_modes"] is False
    assert attempt.namespace == "other"


def test_review_blocks_while_the_old_claim_object_still_exists(rebinder, sim):
    # The volume belongs to the current claim object, and that object exists:
    # nothing to hand back, and the "deleted" rule must fail.
    live = rebinder.kube.get_claim(NS, PVC)
    volume = rebinder.kube.get_volume(PV)
    rebinder.kube.bind_volume(
        PV,
        expected_pv_uid=volume.uid,
        expected_resource_version=volume.resource_version,
        claim_namespace=NS,
        claim_name=PVC,
        claim_uid=live.uid,
    )
    attempt = rebinder.review(PV, NS, "data-cache-0")
    checks = checks_of(attempt)

    assert checks["old_claim_deleted"] is False
    assert checks["target_is_not_old"] is False
    assert attempt.state is RebindState.BLOCKED


def test_review_rejects_volume_with_storage_class(rebinder, sim):
    sim.post(f"/api/sim/volumes/{PV}/storageclass", json={"storageClassName": "fast"})
    attempt = rebinder.review(PV, NS, PVC)
    assert checks_of(attempt)["no_storage_class"] is False
    assert attempt.state is RebindState.BLOCKED


def test_review_rejects_volume_that_is_not_released(rebinder, sim):
    # Bind the volume to the live claim and let the controller finish: the
    # volume is Bound, so it is not a candidate for a hand-back.
    live = rebinder.kube.get_claim(NS, PVC)
    volume = rebinder.kube.get_volume(PV)
    rebinder.kube.bind_volume(
        PV,
        expected_pv_uid=volume.uid,
        expected_resource_version=volume.resource_version,
        claim_namespace=NS,
        claim_name=PVC,
        claim_uid=live.uid,
    )
    sim.post(f"/api/sim/persistentvolumes/{PV}/advance")

    attempt = rebinder.review(PV, NS, PVC)
    checks = checks_of(attempt)
    assert checks["released"] is False
    assert checks["pvc_pending"] is False
    assert attempt.state is RebindState.BLOCKED


def test_confirm_writes_only_the_claim_ref_and_keeps_the_rest(rebinder):
    before = rebinder.kube.get_volume(PV)
    attempt = rebinder.review(PV, NS, PVC)
    target_uid = attempt.target_uid

    result = rebinder.confirm(attempt.attempt_id)

    assert result.patched
    assert result.state is RebindState.PENDING
    assert "待绑定" in result.message

    after = rebinder.kube.get_volume(PV)
    assert after.uid == before.uid
    assert after.capacity == before.capacity
    assert after.access_modes == before.access_modes
    assert after.reclaim_policy == before.reclaim_policy
    assert after.storage_class == before.storage_class
    assert after.volume_mode == before.volume_mode
    assert after.claim_ref.namespace == NS
    assert after.claim_ref.name == PVC
    assert after.claim_ref.uid == target_uid, "claimRef carries the target UID"
    # The underlying disk handle and capacity are still there.
    assert after.source == before.source


def test_bound_is_reported_only_after_the_controller_finishes(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    rebinder.confirm(attempt.attempt_id)
    rebinder.observe(attempt.attempt_id)
    assert attempt.state is RebindState.PENDING

    sim.post(f"/api/sim/persistentvolumes/{PV}/advance")
    rebinder.observe(attempt.attempt_id)
    assert attempt.state is RebindState.BOUND
    assert "已绑定" in attempt.message


def test_target_uid_change_between_review_and_confirm_is_refused(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    old_target_uid = attempt.target_uid

    sim.post(f"/api/sim/claims/{NS}/{PVC}/replace", json={"volumeName": PV})
    result = rebinder.confirm(attempt.attempt_id)

    assert result.state is RebindState.STALE
    assert "UID 已变化" in result.message
    assert result.patched is False
    volume = rebinder.kube.get_volume(PV)
    assert volume.claim_ref.uid != old_target_uid
    assert volume.phase == "Released", "nothing was handed over"


def test_volume_uid_change_between_review_and_confirm_is_refused(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    sim.post(f"/api/sim/volumes/{PV}/recreate")

    result = rebinder.confirm(attempt.attempt_id)

    assert result.state is RebindState.STALE
    assert "卷 UID 已变化" in result.message
    assert result.patched is False


def test_target_disappearing_before_confirm_is_reported(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    sim.post(f"/api/sim/claims/{NS}/{PVC}/delete")

    result = rebinder.confirm(attempt.attempt_id)

    assert result.state is RebindState.TARGET_GONE
    assert "已消失" in result.message
    assert result.patched is False


def test_ownership_change_between_review_and_confirm_is_refused(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    volume = rebinder.kube.get_volume(PV)
    # Someone else moves the volume onto the other candidate.
    response = sim.put(
        f"/api/v1/persistentvolumes/{PV}",
        json={
            "metadata": {"resourceVersion": volume.resource_version},
            "spec": {"claimRef": {"namespace": "other", "name": PVC}},
        },
    )
    assert response.status_code == 200

    result = rebinder.confirm(attempt.attempt_id)

    assert result.state is RebindState.STALE
    assert "归属已变化" in result.message
    assert result.patched is False


def test_conditional_update_conflict_is_reported(rebinder, sim):
    attempt = rebinder.review(PV, NS, PVC)
    # Acquire the real resourceVersion behind the manager's back, so the
    # conditional replace is refused by the server itself.
    volume = rebinder.kube.get_volume(PV)
    sim.post(f"/api/sim/volumes/{PV}/storageclass", json={"storageClassName": ""})

    original_get = rebinder.kube.get_volume
    stale = {"version": volume.resource_version}

    def racing_get(name):
        info = original_get(name)
        if name == PV and stale.get("version"):
            # First read (preflight) hands back the old version, then the
            # server-side version advances before bind_volume reads again.
            sim.post(f"/api/sim/volumes/{PV}/storageclass", json={"storageClassName": ""})
            stale["version"] = ""
        return info

    rebinder.kube.get_volume = racing_get
    try:
        result = rebinder.confirm(attempt.attempt_id)
    finally:
        rebinder.kube.get_volume = original_get

    assert result.state is RebindState.CONFLICT
    assert "冲突" in result.message
    assert result.patched is False


def test_writing_helper_refuses_a_changed_resource_version(rebinder, sim):
    volume = rebinder.kube.get_volume(PV)
    sim.post(f"/api/sim/volumes/{PV}/storageclass", json={"storageClassName": ""})
    try:
        rebinder.kube.bind_volume(
            PV,
            expected_pv_uid=volume.uid,
            expected_resource_version=volume.resource_version,
            claim_namespace=NS,
            claim_name=PVC,
            claim_uid=rebinder.kube.get_claim(NS, PVC).uid,
        )
    except UpdateConflict as exc:
        assert "resourceVersion" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("a stale resourceVersion was accepted")


def test_review_blocks_when_volume_has_no_claim_ref(rebinder, sim):
    # A Released volume with no claimRef gives no evidence an old claim was
    # deleted, so it is not something this page can verify.
    volume = rebinder.kube.get_volume(PV)
    response = sim.put(
        f"/api/v1/persistentvolumes/{PV}",
        json={
            "metadata": {"resourceVersion": volume.resource_version},
            "spec": {"claimRef": None},
        },
    )
    assert response.status_code == 200

    attempt = rebinder.review(PV, NS, PVC)
    checks = checks_of(attempt)
    assert checks["old_claim_deleted"] is False
    assert attempt.state is RebindState.BLOCKED


def test_observe_reports_api_failure(rebinder):
    attempt = rebinder.review(PV, NS, PVC)
    rebinder.confirm(attempt.attempt_id)

    from app.kube import KubeError

    def broken(name):
        raise KubeError("connection reset by peer")

    original = rebinder.kube.get_volume
    rebinder.kube.get_volume = broken
    try:
        rebinder.observe(attempt.attempt_id)
    finally:
        rebinder.kube.get_volume = original

    assert attempt.state is RebindState.ERROR
    assert "接口" in attempt.message or "回查失败" in attempt.message
    assert "connection reset" in attempt.message


def test_confirm_twice_is_refused(rebinder):
    attempt = rebinder.review(PV, NS, PVC)
    rebinder.confirm(attempt.attempt_id)
    try:
        rebinder.confirm(attempt.attempt_id)
    except RebindError:
        pass
    else:  # pragma: no cover
        raise AssertionError("a second confirmation was allowed")


def test_blocked_attempt_cannot_be_confirmed(rebinder):
    attempt = rebinder.review(PV, "other", PVC)
    assert attempt.state is RebindState.BLOCKED
    try:
        rebinder.confirm(attempt.attempt_id)
    except RebindError:
        pass
    else:  # pragma: no cover
        raise AssertionError("a blocked review was confirmed")


def test_simulator_rejects_stale_persistent_volume_write(rebinder, sim):
    volume = rebinder.kube.get_volume(PV)
    stale = str(int(volume.resource_version) - 1)
    response = sim.put(
        f"/api/v1/persistentvolumes/{PV}",
        json={
            "metadata": {"resourceVersion": stale},
            "spec": {"claimRef": {"namespace": NS, "name": PVC}},
        },
    )
    assert response.status_code == 409
    assert "Conflict" in response.text


def test_attempts_survive_manager_restart(rebinder, tmp_path, kube):
    from app.rebind import RebindManager
    from app.store import RebindStore

    store = RebindStore(tmp_path / "state.json")
    rebinder.store = store
    attempt = rebinder.review(PV, NS, PVC)
    rebinder.confirm(attempt.attempt_id)

    restored = RebindManager(kube, RebindStore(tmp_path / "state.json"))
    found = restored.get(attempt.attempt_id)
    assert found is not None
    assert found.patched
    assert found.target_uid == attempt.target_uid
    assert found.state is RebindState.PENDING

    # Binding state is re-read from the cluster, not from the file.
    restored.observe(attempt.attempt_id)
    assert found.state is RebindState.PENDING
