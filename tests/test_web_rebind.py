"""HTTP-level tests for the volume hand-back pages."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

PV = "pv-cache-data"


@pytest.fixture()
def client(simulator_url, monkeypatch):
    monkeypatch.setenv("DRAIN_KUBE_MODE", "host")
    monkeypatch.setenv("DRAIN_KUBE_HOST", simulator_url)
    return TestClient(create_app())


def review(client: TestClient, pv: str, namespace: str, name: str) -> str:
    response = client.post(
        "/rebind", data={"pv": pv, "namespace": namespace, "pvc": name},
        follow_redirects=False,
    )
    assert response.status_code == 303
    return response.headers["location"].rsplit("/", 1)[-1]


def test_rebind_page_lists_volume_and_candidates(client):
    page = client.get("/rebind").text
    assert PV in page
    assert "Retain" in page
    assert "shop/data-cache-0" in page
    assert "other/data-cache-0" in page
    assert "重建的 StatefulSet 接回原盘" in page


def test_review_page_shows_identities_and_checks(client):
    attempt_id = review(client, PV, "shop", "data-cache-0")
    page = client.get(f"/rebind/{attempt_id}").text

    assert "校验通过" in page
    assert "原 PVC 已删除" in page
    assert "目标状态为 Pending" in page
    assert "容量满足申请" in page
    assert "确认交接（回查并重新校验）" in page


def test_rejected_review_shows_which_checks_failed(client):
    attempt_id = review(client, PV, "other", "data-cache-0")
    page = client.get(f"/rebind/{attempt_id}").text

    assert "校验未通过" in page
    assert "目标在原命名空间" in page
    assert "容量满足申请" in page
    assert "确认交接（回查并重新校验）" not in page


def test_review_unknown_volume_is_flagged_not_written(client):
    attempt_id = review(client, "pv-nope", "shop", "data-cache-0")
    page = client.get(f"/rebind/{attempt_id}").text
    assert "不存在" in page
    assert "确认交接（回查并重新校验）" not in page


def test_confirm_then_pending_then_bound(client, sim):
    attempt_id = review(client, PV, "shop", "data-cache-0")
    response = client.post(f"/rebind/{attempt_id}/confirm", follow_redirects=False)
    assert response.status_code == 303

    page = client.get(f"/rebind/{attempt_id}").text
    assert "待绑定" in page
    assert "重新回查绑定状态" in page

    sim.post(f"/api/sim/persistentvolumes/{PV}/advance")
    page = client.get(f"/rebind/{attempt_id}").text
    assert "已绑定" in page
    assert "PV pv-cache-data" in page


def test_confirm_after_target_uid_change_asks_for_review(client, sim):
    attempt_id = review(client, PV, "shop", "data-cache-0")
    sim.post("/api/sim/claims/shop/data-cache-0/replace", json={"volumeName": PV})

    response = client.post(f"/rebind/{attempt_id}/confirm", follow_redirects=False)
    assert response.status_code == 303
    assert "error=" in response.headers["location"]

    page = client.get(f"/rebind/{attempt_id}").text
    assert "需要重新核对" in page
    assert "UID 已变化" in page
    assert "重新回查绑定状态" not in page


def test_target_disappearing_is_reported_with_reason(client, sim):
    attempt_id = review(client, PV, "shop", "data-cache-0")
    client.post(f"/rebind/{attempt_id}/confirm", follow_redirects=False)
    sim.post("/api/sim/claims/shop/data-cache-0/delete")

    page = client.get(f"/rebind/{attempt_id}").text
    assert "目标已消失" in page
    assert "已消失" in page


def test_unknown_attempt_renders_notice(client):
    response = client.get("/rebind/nope")
    assert response.status_code == 200
    assert "无法显示交接记录" in response.text
    assert "返回卷交接" in response.text
