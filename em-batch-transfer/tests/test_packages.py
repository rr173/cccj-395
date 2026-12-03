"""可追溯电镜结果包：站端校准/结果登记与运营端发布/领取/撤回的端到端测试。

全部使用真实 HTTP（127.0.0.1 随机端口）与真实 SQLite，服务跑在后台线程，
并通过 harness.restart() 验证各服务独立重启后仍按同一规则处理。

覆盖口径（对应需求）：
- 站端：校准 PENDING->CONFIRMED/WITHDRAWN、结果版本不可替换、补录历史实验、
  单版本撤回与整批校准撤回（永久）、运营端断联仍可办理、重启状态不丢；
- 运营端：非空清单第一次受理固定来源、同号异清单拒绝、同号同清单重试沿用；
  待确认->WAITING、断联->WAITING、撤回->UNAVAILABLE（沿引用传递）、
  不存在来源/未发布包/包环->明确报错；多路径去重只交付一份且引用关系可查；
  运营撤回永久、已撤回包仍可查原清单、其它来源完整的包照常交付。
"""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from emalliance.client import ApiError  # noqa: E402
from _util import OperatorHarness, StationHarness  # noqa: E402

SLOT_A = ("2027-03-15T09:00+08:00", "2027-03-15T10:00+08:00")


class StationResultTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)

    def tearDown(self):
        self.s1.stop()
        self._tmp.cleanup()

    def _exp(self, eid="EXP-1", minutes=60):
        self.s1.client.register_experiment(eid, minutes)

    def test_calibration_lifecycle_pending_confirm_withdraw_is_permanent(self):
        _status, r = self.s1.client.register_calibration("CAL-1", "待复核")
        self.assertEqual(r["state"], "PENDING")
        self.assertFalse(r["duplicate"])
        # 同号重试幂等，不改变待确认状态
        _s, r2 = self.s1.client.register_calibration("CAL-1", "待复核")
        self.assertTrue(r2["duplicate"])
        self.assertEqual(r2["state"], "PENDING")
        r3 = self.s1.client.confirm_calibration("CAL-1")
        self.assertEqual(r3["state"], "CONFIRMED")
        # 重复确认幂等
        self.assertTrue(self.s1.client.confirm_calibration("CAL-1")["duplicate"])
        # 撤回后永久不可再确认
        w = self.s1.client.withdraw_calibration("CAL-1")
        self.assertEqual(w["calibration"]["state"], "WITHDRAWN")
        self.assertTrue(self.s1.client.withdraw_calibration("CAL-1")["duplicate"])
        with self.assertRaises(ApiError) as cm:
            self.s1.client.confirm_calibration("CAL-1")
        self.assertEqual(cm.exception.code, "CALIBRATION_WITHDRAWN")
        # 不存在的校准明确 404
        with self.assertRaises(ApiError) as cm:
            self.s1.client.confirm_calibration("NOPE")
        self.assertEqual(cm.exception.code, "CALIBRATION_NOT_FOUND")

    def test_result_requires_registered_experiment_and_calibration(self):
        with self.assertRaises(ApiError) as cm:
            self.s1.client.register_result("GHOST", "v1", {"a": 1}, "CAL-1")
        self.assertEqual(cm.exception.code, "EXPERIMENT_NOT_FOUND")
        self._exp()
        with self.assertRaises(ApiError) as cm:
            self.s1.client.register_result("EXP-1", "v1", {"a": 1}, "CAL-1")
        self.assertEqual(cm.exception.code, "CALIBRATION_NOT_FOUND")
        # 校准存在但待确认时也允许先登记结果（确认后才有资格发布）
        self.s1.client.register_calibration("CAL-1")
        r = self.s1.client.register_result("EXP-1", "v1", {"a": 1}, "CAL-1")
        self.assertEqual(r["state"], "REGISTERED")
        self.assertEqual(r["content"], {"a": 1})

    def test_result_version_content_immutable_correction_uses_new_version(self):
        self._exp()
        self.s1.client.register_calibration("CAL-1")
        self.s1.client.confirm_calibration("CAL-1")
        self.s1.client.register_result("EXP-1", "v1", {"v": 1}, "CAL-1")
        # 已有版本内容不能被替换
        with self.assertRaises(ApiError) as cm:
            self.s1.client.register_result("EXP-1", "v1", {"v": 2}, "CAL-1")
        self.assertEqual(cm.exception.code, "RESULT_VERSION_EXISTS")
        # 原内容原样保留
        self.assertEqual(self.s1.client.get_result("EXP-1", "v1")["content"], {"v": 1})
        # 更正用新版本登记
        r = self.s1.client.register_result("EXP-1", "v2", {"v": 2}, "CAL-1")
        self.assertEqual(r["version"], "v2")

    def test_backfill_result_for_old_experiment(self):
        # 过去登记的实验也可补录结果（先实验、后校准/结果）
        self._exp("OLD-EXP", 90)
        self.s1.client.register_calibration("CAL-OLD")
        self.s1.client.confirm_calibration("CAL-OLD")
        r = self.s1.client.register_result("OLD-EXP", "v1", {"old": True}, "CAL-OLD")
        self.assertEqual(r["state"], "REGISTERED")
        # 预约核销写入的就是同一个 experiments 台账（见 test_reservations），
        # 因此核销产生的实验编号在此同样可关联结果：
        self._exp("VERIFY-EXP", 60)
        self.s1.client.register_result("VERIFY-EXP", "v1", {"k": "v"}, "CAL-OLD")
        self.assertEqual(
            self.s1.client.get_result("VERIFY-EXP", "v1")["calibration_id"],
            "CAL-OLD")

    def test_withdraw_single_result_is_permanent_and_idempotent(self):
        self._exp()
        self.s1.client.register_calibration("CAL-1")
        self.s1.client.confirm_calibration("CAL-1")
        self.s1.client.register_result("EXP-1", "v1", {"a": 1}, "CAL-1")
        w = self.s1.client.withdraw_result("EXP-1", "v1")
        self.assertEqual(w["state"], "WITHDRAWN")
        self.assertTrue(self.s1.client.withdraw_result("EXP-1", "v1")["duplicate"])
        with self.assertRaises(ApiError) as cm:
            self.s1.client.withdraw_result("EXP-1", "ghost")
        self.assertEqual(cm.exception.code, "RESULT_NOT_FOUND")

    def test_withdraw_calibration_batch_covers_all_linked_results(self):
        # 同一校准覆盖多个实验
        for eid in ("EXP-A", "EXP-B"):
            self._exp(eid, 30)
        self.s1.client.register_calibration("CAL-X")
        self.s1.client.confirm_calibration("CAL-X")
        self.s1.client.register_result("EXP-A", "v1", {"i": 1}, "CAL-X")
        self.s1.client.register_result("EXP-B", "v1", {"i": 2}, "CAL-X")
        w = self.s1.client.withdraw_calibration("CAL-X")
        ids = {(r["experiment_id"], r["version"]) for r in w["withdrawn_results"]}
        self.assertEqual(ids, {("EXP-A", "v1"), ("EXP-B", "v1")})
        for eid in ("EXP-A", "EXP-B"):
            self.assertEqual(
                self.s1.client.get_result(eid, "v1")["state"], "WITHDRAWN")
        # 审计可追溯
        actions = {a["action"] for a in self.s1.client.result_audit()["audit"]}
        self.assertIn("calibration_withdrawn", actions)
        self.assertIn("result_withdrawn", actions)

    def test_station_works_without_operator_and_survives_restart(self):
        # 不创建运营端，站端独立办理全部校准/结果业务
        self._exp()
        self.s1.client.register_calibration("CAL-1")
        self.s1.client.confirm_calibration("CAL-1")
        self.s1.client.register_result("EXP-1", "v1", {"a": 1}, "CAL-1")
        self.s1.client.withdraw_result("EXP-1", "v1")
        self.s1.restart()
        self.assertEqual(self.s1.client.get_calibration("CAL-1")["state"], "CONFIRMED")
        self.assertEqual(
            self.s1.client.get_result("EXP-1", "v1")["state"], "WITHDRAWN")
        # 撤回永久：重启后仍不能覆盖登记
        with self.assertRaises(ApiError) as cm:
            self.s1.client.register_result("EXP-1", "v1", {"a": 2}, "CAL-1")
        self.assertEqual(cm.exception.code, "RESULT_VERSION_EXISTS")

    def test_resolve_refs_classifies_states(self):
        self._exp("E1", 30)
        self._exp("E2", 30)
        self.s1.client.register_calibration("CAL-P")           # 待确认
        self.s1.client.register_calibration("CAL-C")
        self.s1.client.confirm_calibration("CAL-C")
        self.s1.client.register_result("E1", "ok", {"x": 1}, "CAL-C")
        self.s1.client.register_result("E1", "pend", {"x": 2}, "CAL-P")
        self.s1.client.register_result("E2", "ok", {"x": 3}, "CAL-C")
        self.s1.client.withdraw_result("E2", "ok")
        resp = self.s1.client.resolve_refs([
            {"experiment_id": "E1", "version": "ok"},
            {"experiment_id": "E1", "version": "pend"},
            {"experiment_id": "E2", "version": "ok"},
            {"experiment_id": "E1", "version": "missing"},
        ])
        states = {(r["experiment_id"], r["version"]): r["state"]
                  for r in resp["results"]}
        self.assertEqual(states[("E1", "ok")], "valid")
        self.assertEqual(states[("E1", "pend")], "pending")
        self.assertEqual(states[("E2", "ok")], "result_withdrawn")
        self.assertEqual(states[("E1", "missing")], "not_found")
        # 实验存在但缺该版本，明确标注而非等待
        self.assertTrue(resp["results"][3]["experiment_registered"])


class PackageFlowTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2])
        # 基础数据：S1 两个实验、S1 一个待确认校准 + 一个已确认校准、S2 一个已确认校准
        self.s1.client.register_experiment("EXP-1", 60)
        self.s1.client.register_experiment("EXP-2", 60)
        self.s2.client.register_experiment("EXP-9", 30)
        self.s1.client.register_calibration("CAL-P")            # 保持 PENDING
        self.s1.client.register_calibration("CAL-A")
        self.s1.client.confirm_calibration("CAL-A")
        self.s2.client.register_calibration("CAL-B")
        self.s2.client.confirm_calibration("CAL-B")
        self.s1.client.register_result("EXP-1", "v1", {"em": 1}, "CAL-A")
        self.s1.client.register_result("EXP-1", "v2", {"em": 2}, "CAL-A")
        self.s1.client.register_result("EXP-2", "v1", {"em": 3}, "CAL-A")
        self.s1.client.register_result("EXP-1", "vp", {"em": 9}, "CAL-P")
        self.s2.client.register_result("EXP-9", "v1", {"em": 7}, "CAL-B")

    def tearDown(self):
        self.op.stop()
        self.s1.stop()
        self.s2.stop()
        self._tmp.cleanup()

    def _r(self, station, exp, version):
        return {"type": "result", "station_id": station,
                "experiment_id": exp, "version": version}

    def _p(self, pkg):
        return {"type": "package", "package_id": pkg}

    # ---------- 发布基本规则 ----------
    def test_publish_delivered_and_fetch_returns_contents_with_sources(self):
        r = self.op.client.publish_package("PKG-1", [
            self._r("S1", "EXP-1", "v1"), self._r("S2", "EXP-9", "v1")])
        self.assertEqual(r["status"], "DELIVERED")
        f = self.op.client.fetch_package("PKG-1")
        self.assertEqual(f["status"], "DELIVERED")
        self.assertEqual(len(f["contents"]), 2)
        keys = {(c["station_id"], c["experiment_id"], c["version"])
                for c in f["contents"]}
        self.assertEqual(keys, {("S1", "EXP-1", "v1"), ("S2", "EXP-9", "v1")})
        for c in f["contents"]:
            self.assertIn("content", c)
            self.assertIn("calibration_id", c)

    def test_empty_or_bad_manifest_rejected(self):
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-BAD", [])
        self.assertEqual(cm.exception.status, 400)
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-BAD2", [{"type": "result"}])
        self.assertEqual(cm.exception.status, 400)
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-BAD3", [
                self._r("S404", "EXP-1", "v1")])
        self.assertEqual(cm.exception.code, "UNKNOWN_STATION")

    def test_pending_calibration_means_waiting_then_delivered_after_confirm(self):
        r = self.op.client.publish_package("PKG-W", [
            self._r("S1", "EXP-1", "vp")])
        self.assertEqual(r["status"], "WAITING")
        # 等待期间不交付内容
        self.assertEqual(r["contents"], [])
        self.assertTrue(any(p["kind"] == "calibration_pending"
                            for p in r["problems"]))
        # 校准确认后，沿用原编号和清单重试即发布成功
        self.s1.client.confirm_calibration("CAL-P")
        r2 = self.op.client.publish_package("PKG-W", [
            self._r("S1", "EXP-1", "vp")])
        self.assertEqual(r2["status"], "DELIVERED")
        self.assertEqual(
            self.op.client.fetch_package("PKG-W")["status"], "DELIVERED")

    def test_missing_source_is_explicit_error_not_waiting(self):
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-MISS", [
                self._r("S1", "EXP-1", "ghost-version")])
        self.assertEqual(cm.exception.status, 422)
        self.assertEqual(cm.exception.code, "MANIFEST_SOURCE_ERROR")
        self.assertTrue(any(p["kind"] == "source_not_found"
                            for p in cm.exception.details["problems"]))
        # 引用不存在的包也明确报错
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-MISS2", [self._p("GHOST-PKG")])
        self.assertEqual(cm.exception.status, 422)

    def test_first_acceptance_fixes_manifest_same_id_diff_manifest_rejected(self):
        self.op.client.publish_package("PKG-FIX", [
            self._r("S1", "EXP-1", "v1")])
        # 同号同清单重试：沿用原编号，结论一致
        again = self.op.client.publish_package("PKG-FIX", [
            self._r("S1", "EXP-1", "v1")])
        self.assertEqual(again["status"], "DELIVERED")
        # 同号不同清单：拒绝
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-FIX", [
                self._r("S1", "EXP-1", "v2")])
        self.assertEqual(cm.exception.code, "PACKAGE_MANIFEST_CONFLICT")
        # 原清单仍可查、未被替换
        row = self.op.client.get_package("PKG-FIX")
        self.assertEqual(row["manifest"][0]["version"], "v1")

    def test_retry_history_publish_cannot_revive_withdrawn_result(self):
        # 首次发布时因来源撤回而不可用；撤回永久，同号重试不能恢复
        self.op.client.publish_package("PKG-DEAD", [
            self._r("S1", "EXP-2", "v1")])
        self.s1.client.withdraw_result("EXP-2", "v1")
        f = self.op.client.fetch_package("PKG-DEAD")
        self.assertEqual(f["status"], "UNAVAILABLE")
        # 同号同清单重试发布仍是不可用，且不会重新标记发布
        retry = self.op.client.publish_package("PKG-DEAD", [
            self._r("S1", "EXP-2", "v1")])
        self.assertEqual(retry["status"], "UNAVAILABLE")

    # ---------- 包间引用、去重、引用关系 ----------
    def test_package_references_dedup_and_visible_edges(self):
        self.op.client.publish_package("PKG-BASE", [
            self._r("S1", "EXP-1", "v1"), self._r("S2", "EXP-9", "v1")])
        # 同一原始版本经两条引用路径（直接 + 包引用）进入
        r = self.op.client.publish_package("PKG-REF", [
            self._p("PKG-BASE"), self._r("S1", "EXP-1", "v1")])
        self.assertEqual(r["status"], "DELIVERED")
        f = self.op.client.fetch_package("PKG-REF")
        self.assertEqual(len(f["contents"]), 2)  # 去重后只两份
        refs = self.op.client.package_references("PKG-REF")
        self.assertEqual(refs["package_edges"],
                         [{"from_package": "PKG-REF", "to_package": "PKG-BASE"}])
        self.assertEqual(len(refs["result_sources"]), 2)
        self.assertEqual(refs["package_closure"], ["PKG-REF", "PKG-BASE"])

    def test_referencing_unpublished_package_is_error(self):
        # PKG-W 处于 WAITING（未发布成功），引用它应明确报错
        self.op.client.publish_package("PKG-W", [
            self._r("S1", "EXP-1", "vp")])
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-CHILD", [self._p("PKG-W")])
        self.assertEqual(cm.exception.status, 422)
        self.assertTrue(any(p["kind"] == "package_not_published"
                            for p in cm.exception.details["problems"]))

    def test_transitive_closure_spans_multiple_package_levels(self):
        # 三级包引用链 PKG-L3 -> PKG-L2 -> PKG-L1 -> 原始结果
        self.op.client.publish_package("PKG-L1", [
            self._r("S1", "EXP-1", "v1")])
        self.op.client.publish_package("PKG-L2", [self._p("PKG-L1")])
        self.op.client.publish_package("PKG-L3", [
            self._p("PKG-L2"), self._r("S2", "EXP-9", "v1")])
        refs = self.op.client.package_references("PKG-L3")
        self.assertEqual(refs["package_closure"],
                         ["PKG-L3", "PKG-L2", "PKG-L1"])
        self.assertEqual(len(refs["package_edges"]), 2)
        f = self.op.client.fetch_package("PKG-L3")
        self.assertEqual(f["status"], "DELIVERED")
        self.assertEqual(len(f["contents"]), 2)
        # 撤回沿三级链传递
        self.s1.client.withdraw_result("EXP-1", "v1")
        self.assertEqual(
            self.op.client.fetch_package("PKG-L3")["status"], "UNAVAILABLE")
        self.assertEqual(
            self.op.client.fetch_package("PKG-L2")["status"], "UNAVAILABLE")
        # S2 来源本身仍有效，独立包照常交付
        self.assertEqual(
            self.op.client.publish_package(
                "PKG-SOLO", [self._r("S2", "EXP-9", "v1")])["status"],
            "DELIVERED")

    # ---------- 撤回传递 ----------
    def test_withdraw_result_propagates_along_references(self):
        self.op.client.publish_package("PKG-A", [
            self._r("S1", "EXP-1", "v1")])
        self.op.client.publish_package("PKG-B", [self._p("PKG-A")])
        self.op.client.publish_package("PKG-C", [self._p("PKG-B")])
        self.s1.client.withdraw_result("EXP-1", "v1")
        for pid in ("PKG-A", "PKG-B", "PKG-C"):
            f = self.op.client.fetch_package(pid)
            self.assertEqual(f["status"], "UNAVAILABLE", pid)
            self.assertEqual(f["contents"], [])
        # 其它来源完整、仍然有效的包照常交付
        ok = self.op.client.publish_package("PKG-OK", [
            self._r("S2", "EXP-9", "v1")])
        self.assertEqual(ok["status"], "DELIVERED")

    def test_withdraw_calibration_propagates_to_dependent_packages(self):
        self.op.client.publish_package("PKG-CAL", [
            self._r("S2", "EXP-9", "v1")])
        self.s2.client.withdraw_calibration("CAL-B")
        f = self.op.client.fetch_package("PKG-CAL")
        self.assertEqual(f["status"], "UNAVAILABLE")
        # 整批撤回校准会联动撤回关联结果，因此问题原因为校准撤回或其联动的结果撤回
        self.assertTrue(any(p["kind"] in ("calibration_withdrawn",
                                          "CALIBRATION_WITHDRAWN",
                                          "RESULT_VERSION_WITHDRAWN")
                            for p in f["problems"]))

    def test_operator_withdraw_is_permanent_and_manifest_still_queryable(self):
        self.op.client.publish_package("PKG-O", [
            self._r("S1", "EXP-1", "v1")])
        w = self.op.client.withdraw_package("PKG-O", "运营撤回")
        self.assertEqual(w["status"], "WITHDRAWN")
        self.assertTrue(self.op.client.withdraw_package("PKG-O")["duplicate"])
        f = self.op.client.fetch_package("PKG-O")
        self.assertEqual(f["status"], "UNAVAILABLE")
        # 已撤回的包仍可查询原清单
        row = self.op.client.get_package("PKG-O")
        self.assertEqual(row["status"], "WITHDRAWN")
        self.assertEqual(row["manifest"][0]["version"], "v1")
        # 重试历史发布不能恢复已撤回包
        retry = self.op.client.publish_package("PKG-O", [
            self._r("S1", "EXP-1", "v1")])
        self.assertEqual(retry["status"], "UNAVAILABLE")
        # 撤回不存在的包明确 404
        with self.assertRaises(ApiError) as cm:
            self.op.client.withdraw_package("NEVER")
        self.assertEqual(cm.exception.code, "PACKAGE_NOT_FOUND")

    def test_fetch_unknown_package_is_404(self):
        with self.assertRaises(ApiError) as cm:
            self.op.client.fetch_package("NEVER-SEEN")
        self.assertEqual(cm.exception.code, "PACKAGE_NOT_FOUND")

    def test_never_published_package_cannot_be_fetched_by_get_alone(self):
        # 首次发布时校准待确认 -> 仅受理未发布
        r = self.op.client.publish_package("PKG-NP", [
            self._r("S1", "EXP-1", "vp")])
        self.assertEqual(r["status"], "WAITING")
        # 校准随后确认、来源齐备：GET 仍不隐式发布，领取返回等待并提示重试发布
        self.s1.client.confirm_calibration("CAL-P")
        f = self.op.client.fetch_package("PKG-NP")
        self.assertEqual(f["status"], "WAITING")
        self.assertEqual(f["contents"], [])
        self.assertTrue(any(p["kind"] == "package_not_published"
                            for p in f["problems"]))
        # 用原编号原清单重试发布成功后，才可以领取内容
        pub = self.op.client.publish_package("PKG-NP", [
            self._r("S1", "EXP-1", "vp")])
        self.assertEqual(pub["status"], "DELIVERED")
        f2 = self.op.client.fetch_package("PKG-NP")
        self.assertEqual(f2["status"], "DELIVERED")
        self.assertEqual(len(f2["contents"]), 1)

    def test_never_published_package_with_withdrawn_source_fetches_unavailable(self):
        # 受理后来源被撤回：领取直接不可用，而非等待
        self.op.client.publish_package("PKG-NP2", [
            self._r("S1", "EXP-2", "v1")])
        self.s1.client.withdraw_result("EXP-2", "v1")
        f = self.op.client.fetch_package("PKG-NP2")
        self.assertEqual(f["status"], "UNAVAILABLE")
        self.assertEqual(f["contents"], [])

    # ---------- 断联与重启 ----------
    def test_station_offline_means_waiting_then_retry_succeeds(self):
        r = self.op.client.publish_package("PKG-OFF", [
            self._r("S1", "EXP-1", "v2")])
        self.assertEqual(r["status"], "DELIVERED")
        self.s1.stop()
        # 已发布包在来源站断联时不能确认状态 -> 等待，绝不误交付
        f = self.op.client.fetch_package("PKG-OFF")
        self.assertEqual(f["status"], "WAITING")
        self.assertTrue(any(p["kind"] == "station_unreachable"
                            for p in f["problems"]))
        # 断联期间新发布也只能等待
        r2 = self.op.client.publish_package("PKG-OFF2", [
            self._r("S1", "EXP-1", "v1")])
        self.assertEqual(r2["status"], "WAITING")
        self.s1.restart()
        self.assertEqual(
            self.op.client.fetch_package("PKG-OFF")["status"], "DELIVERED")
        # 原编号原清单重试，受理记录不重复创建
        r3 = self.op.client.publish_package("PKG-OFF2", [
            self._r("S1", "EXP-1", "v1")])
        self.assertEqual(r3["status"], "DELIVERED")

    def test_operator_restart_keeps_manifest_and_rules(self):
        self.op.client.publish_package("PKG-R", [
            self._r("S1", "EXP-1", "v1"), self._r("S2", "EXP-9", "v1")])
        self.op.restart()
        f = self.op.client.fetch_package("PKG-R")
        self.assertEqual(f["status"], "DELIVERED")
        self.assertEqual(len(f["contents"]), 2)
        # 重启后同号异清单仍被拒绝
        with self.assertRaises(ApiError) as cm:
            self.op.client.publish_package("PKG-R", [
                self._r("S1", "EXP-1", "v2")])
        self.assertEqual(cm.exception.code, "PACKAGE_MANIFEST_CONFLICT")
        # 重启后撤回仍然有效且永久
        self.s1.client.withdraw_result("EXP-1", "v1")
        self.assertEqual(
            self.op.client.fetch_package("PKG-R")["status"], "UNAVAILABLE")

    def test_only_involved_stations_are_contacted(self):
        # S3 未参与任何来源：停掉它不影响只涉及 S1/S2 的发布与领取
        s3 = StationHarness(self.tmp, "S3", 200)
        op3 = OperatorHarness(self.tmp, [self.s1, self.s2, s3])
        r = op3.client.publish_package("PKG-ISO", [
            self._r("S1", "EXP-1", "v1")])
        self.assertEqual(r["status"], "DELIVERED")
        s3.stop()
        self.assertEqual(
            op3.client.fetch_package("PKG-ISO")["status"], "DELIVERED")
        op3.stop()

    def test_every_fetch_re_evaluates_live_validity(self):
        self.op.client.publish_package("PKG-LIVE", [
            self._r("S1", "EXP-1", "v2")])
        self.assertEqual(
            self.op.client.fetch_package("PKG-LIVE")["status"], "DELIVERED")
        self.s1.client.withdraw_result("EXP-1", "v2")
        # 不重新发布，下一次领取即时反映撤回
        self.assertEqual(
            self.op.client.fetch_package("PKG-LIVE")["status"], "UNAVAILABLE")

    def test_booking_verified_experiment_can_link_and_publish_result(self):
        # 完整走预约 -> 站端核销（写入 experiments 台账）-> 关联结果 -> 发布领取
        slot = ("2027-04-20T09:00+08:00", "2027-04-20T10:00+08:00")
        _st, booking = self.op.client.booking_create({
            "request_id": "BK-PKG-1", "station_id": "S1",
            "start": slot[0], "end": slot[1]})
        rid, token = booking["reservation_id"], booking["confirmation_token"]
        _st2, verified = self.s1.client.reservation_verify(rid, {
            "request_id": "VR-PKG-1", "confirmation": token,
            "experiment_id": "EXP-BOOKED"})
        self.assertEqual(verified["state"], "VERIFIED")
        # 核销产生的实验编号现在可关联校准与结果
        self.s1.client.register_calibration("CAL-BOOK")
        self.s1.client.confirm_calibration("CAL-BOOK")
        self.s1.client.register_result(
            "EXP-BOOKED", "v1", {"source": "booking-verified"}, "CAL-BOOK")
        r = self.op.client.publish_package("PKG-BOOK", [
            self._r("S1", "EXP-BOOKED", "v1")])
        self.assertEqual(r["status"], "DELIVERED")
        f = self.op.client.fetch_package("PKG-BOOK")
        self.assertEqual(f["contents"][0]["content"],
                         {"source": "booking-verified"})

    def test_concurrent_publish_same_id_accepted_once_and_fetches_consistent(self):
        import threading
        manifest = [self._r("S1", "EXP-1", "v1"), self._r("S2", "EXP-9", "v1")]
        outcomes = []

        def worker():
            try:
                outcomes.append(self.op.client.publish_package("PKG-CONC", manifest))
            except ApiError as e:  # 同号异清单不会发生；记录任何意外业务错误
                outcomes.append(e)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(outcomes), 8)
        self.assertTrue(all(not isinstance(o, ApiError) for o in outcomes))
        self.assertTrue(all(o["status"] == "DELIVERED" for o in outcomes))
        # 清单只受理一次：库里只有一行，且每次领取内容一致
        rows = self.op.client.list_packages()["packages"]
        self.assertEqual([r for r in rows if r["package_id"] == "PKG-CONC"]
                         .__len__(), 1)
        f1 = self.op.client.fetch_package("PKG-CONC")
        f2 = self.op.client.fetch_package("PKG-CONC")
        self.assertEqual(f1["contents"], f2["contents"])
        self.assertEqual(len(f1["contents"]), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
