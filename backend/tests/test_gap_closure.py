"""空窗结案特性契约测试：原因区分、幂等回执、迟到证明归属、更正与覆盖率口径。

与 tests/test_api.py 相同的隔离方式：每个用例用临时目录 + GAP_CLOSURE_DB
环境变量，领域函数每次操作按调用时环境变量打开 SQLite，互不污染。
"""

import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from app.gap_closure import (
    GapError,
    REASON_NO_DATA,
    REASON_PLANNED,
    REASON_QUALITY,
    attach_late_evidence_to_application,
    compute_coverage,
    generate_snapshot,
    get_application,
    get_snapshot,
    list_applications,
    list_corrections,
    list_snapshots,
    list_windows,
    overview,
    register_evidence,
    register_window,
    reset_gap_store,
    resolve_correction,
    submit_application,
)


class GapClosureBase(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.db_path = os.path.join(self.temp, "gap.sqlite3")
        self.env_patch = patch.dict(os.environ, {"GAP_CLOSURE_DB": self.db_path})
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        reset_gap_store()

    # -- 场景构造助手 -------------------------------------------------------

    def close_b08_night(self, **overrides):
        payload = {
            "申请编号": "B08-NIGHT-001",
            "覆盖桥段": "B08",
            "时间窗口": "2026-12-04 20:00:00~2026-12-05 08:00:00",
            "空窗原因": "未收到数据",
            "值守人员": "夜班值守-林",
            "负责人": "负责人-周",
            "应采读数": 120,
        }
        payload.update(overrides)
        return submit_application(payload)

    def close_b08_day(self, **overrides):
        payload = {
            "申请编号": "B08-DAY-001",
            "覆盖桥段": "B08",
            "时间窗口": "2026-12-04 08:00:00~2026-12-04 20:00:00",
            "空窗原因": "计划停采",
            "值守人员": "白班值守-赵",
            "负责人": "负责人-周",
            "应采读数": 200,
            "备注说明": "计划检修停采",
        }
        payload.update(overrides)
        return submit_application(payload)

    def close_b09_quality(self, **overrides):
        payload = {
            "申请编号": "B09-QREJ-001",
            "覆盖桥段": "B09",
            "时间窗口": "2026-12-05 00:00:00~2026-12-05 08:00:00",
            "空窗原因": "质量全拒",
            "值守人员": "值守-林",
            "负责人": "负责人-周",
            "应采读数": 30,
            "被拒读数清单": [
                {"读数编号": "RAW-B09-001", "传感器编号": "SENS-B09-1",
                 "标记类型": "超限", "标记理由": "位移超过阈值"},
                "RAW-B09-002",
            ],
        }
        payload.update(overrides)
        return submit_application(payload)

    def night_certificate(self, evidence_id="CERT-GW-B08-NIGHT-9", **overrides):
        payload = {
            "证明编号": evidence_id,
            "来源": "网关",
            "覆盖桥段": "B08",
            "采集时段": "2026-12-04 20:00~2026-12-05 08:00",
            "到达时刻": "2026-12-05 08:30:00",
            "处理证明": {"处理读数": 118, "状态": "处理完成"},
            "负责人": "负责人-周",
        }
        payload.update(overrides)
        return register_evidence(payload)


class ReasonClassificationTests(GapClosureBase):
    def test_three_reasons_are_distinguished_and_accepted(self):
        planned = self.close_b08_day()
        missing = self.close_b08_night()
        rejected = self.close_b09_quality()

        self.assertEqual(planned["reason_code"], REASON_PLANNED)
        self.assertEqual(planned["空窗原因"], "计划停采")
        self.assertEqual(missing["reason_code"], REASON_NO_DATA)
        self.assertEqual(missing["空窗原因"], "未收到数据")
        # 叙述中的“质量全拒”简称必须能被识别，并归到规范枚举“全部被质量拦截”。
        self.assertEqual(rejected["reason_code"], REASON_QUALITY)
        self.assertEqual(rejected["reason"], "全部被质量拦截")
        self.assertEqual(rejected["reason_short"], "质量全拒")

        for record in (planned, missing, rejected):
            self.assertEqual(record["state"], "已办结")
            self.assertTrue(record["receipt_no"])
            self.assertEqual(record["receipt"]["回执编号"], record["receipt_no"])
            self.assertTrue(record["receipt_immutable"])

    def test_reason_is_mandatory_and_must_be_known(self):
        with self.assertRaises(GapError) as ctx:
            submit_application({"申请编号": "X-1", "覆盖桥段": "B08"})
        self.assertEqual(ctx.exception.status_code, 422)

        with self.assertRaises(GapError) as ctx:
            submit_application({"申请编号": "X-2", "覆盖桥段": "B08", "空窗原因": "莫名其妙"})
        self.assertEqual(ctx.exception.status_code, 422)
        self.assertIn("计划停采", ctx.exception.message)

    def test_bridge_or_window_required(self):
        with self.assertRaises(GapError) as ctx:
            submit_application({"申请编号": "X-3", "空窗原因": "未收到数据"})
        self.assertEqual(ctx.exception.status_code, 422)


class IdempotentReceiptTests(GapClosureBase):
    def test_repeat_submission_and_query_return_original_receipt(self):
        first = self.close_b08_night()
        first_receipt = json.dumps(first["receipt"], ensure_ascii=False, sort_keys=True)

        # 完全相同的载荷重复提交
        repeat = self.close_b08_night()
        self.assertTrue(repeat["replayed"])
        self.assertTrue(repeat["重复查询"])
        self.assertEqual(repeat["receipt_no"], first["receipt_no"])
        self.assertEqual(
            json.dumps(repeat["receipt"], ensure_ascii=False, sort_keys=True),
            first_receipt,
        )

        # 不同键名/时段写法表达同一窗口同一申请，仍返回原回执
        alias_repeat = submit_application({
            "application_no": "B08-NIGHT-001",
            "bridge_segment": "B08",
            "period_start": "2026-12-04 20:00",
            "period_end": "2026-12-05 08:00",
            "reason": "no_data",
            "operator": "夜班值守-林",
            "owner": "负责人-周",
            "expected_readings": 120,
        })
        self.assertTrue(alias_repeat["replayed"])
        self.assertEqual(alias_repeat["receipt_no"], first["receipt_no"])

        # 凭原申请编号反复查询，回执始终一致
        for _ in range(3):
            queried = get_application("B08-NIGHT-001")
            self.assertIsNotNone(queried)
            self.assertEqual(queried["receipt_no"], first["receipt_no"])
            self.assertEqual(queried["reason"], "未收到数据")
            self.assertEqual(
                json.dumps(queried["receipt"], ensure_ascii=False, sort_keys=True),
                first_receipt,
            )

        listing = list_applications()
        self.assertEqual(listing["total"], 1)

        # 凭回执编号也能查到
        by_receipt = get_application(first["receipt_no"])
        self.assertEqual(by_receipt["application_no"], "B08-NIGHT-001")

    def test_same_application_no_with_different_content_is_conflict(self):
        self.close_b08_night()
        with self.assertRaises(GapError) as ctx:
            submit_application({
                "申请编号": "B08-NIGHT-001",
                "覆盖桥段": "B08",
                "时间窗口": "2026-12-04 20:00~2026-12-05 08:00",
                "空窗原因": "计划停采",  # 原因被改成计划停采
                "值守人员": "夜班值守-林",
                "负责人": "负责人-周",
                "应采读数": 120,
            })
        self.assertEqual(ctx.exception.status_code, 409)
        # 原回执不被冲突请求改写
        original = get_application("B08-NIGHT-001")
        self.assertEqual(original["reason"], "未收到数据")
        self.assertEqual(original["receipt"]["空窗原因"], "未收到数据")
        self.assertEqual(list_applications()["total"], 1)

    def test_concurrent_same_application_produces_single_receipt(self):
        payload = {
            "申请编号": "B08-RACE-001",
            "覆盖桥段": "B08",
            "时间窗口": "2026-12-04 22:00~2026-12-05 06:00",
            "空窗原因": "未收到数据",
            "值守人员": "夜班值守-林",
            "负责人": "负责人-周",
            "应采读数": 60,
        }
        barrier = threading.Barrier(8)
        results: list[dict] = []
        errors: list[Exception] = []

        def worker():
            barrier.wait()
            try:
                results.append(submit_application(dict(payload)))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 8)
        receipt_nos = {item["receipt_no"] for item in results}
        app_nos = {item["application_no"] for item in results}
        self.assertEqual(len(receipt_nos), 1)
        self.assertEqual(app_nos, {"B08-RACE-001"})
        self.assertEqual(list_applications()["total"], 1)
        # 恰好一个请求首次办结，其余全部重放
        self.assertEqual(sum(1 for item in results if not item["replayed"]), 1)
        self.assertEqual(sum(1 for item in results if item["replayed"]), 7)


class QualityBasisTests(GapClosureBase):
    def test_all_rejected_window_keeps_rejected_reading_basis(self):
        rejected = self.close_b09_quality()
        basis = rejected["所拒读数依据"]
        self.assertEqual(len(basis), 2)
        ids = {item.get("读数编号") or item.get("ref") for item in basis}
        self.assertEqual(ids, {"RAW-B09-001", "RAW-B09-002"})
        self.assertEqual(rejected["rejected_count"], 2)
        # 依据同时以证据条目持久化，可按申请列出
        evidence_kinds = {item["kind"] for item in rejected["evidence"]}
        self.assertIn("rejected_reading", evidence_kinds)
        self.assertIn("closing_evidence", evidence_kinds)

        again = get_application("B09-QREJ-001")
        self.assertEqual(
            {b.get("读数编号") for b in again["所拒读数依据"] if b.get("读数编号")},
            {"RAW-B09-001", "RAW-B09-002"},
        )
        # 字典形式的依据保留了质量拦截理由
        first_basis = next(b for b in basis if b.get("读数编号") == "RAW-B09-001")
        self.assertEqual(first_basis["标记理由"], "位移超过阈值")


class LateEvidenceAttributionTests(GapClosureBase):
    def test_late_certificate_attributed_to_true_period_and_keeps_receipt(self):
        day = self.close_b08_day()
        night = self.close_b08_night()

        cert = self.night_certificate()
        self.assertEqual(cert["attribution"], "attributed")
        self.assertEqual(cert["application_no"], "B08-NIGHT-001")
        self.assertEqual(cert["window_no"], night["window_no"])
        self.assertTrue(cert["crossed_closing"])
        self.assertTrue(cert["receipt_unchanged"])
        self.assertIsNotNone(cert["correction"])
        self.assertEqual(cert["correction"]["status"], "待处理")
        self.assertEqual(cert["correction"]["assignee"], "负责人-周")

        queried = get_application("B08-NIGHT-001")
        self.assertEqual(queried["receipt_no"], night["receipt_no"])
        self.assertEqual(queried["reason"], "未收到数据")
        self.assertEqual(len(queried["late_evidence"]), 1)
        self.assertEqual(queried["late_evidence"][0]["evidence_id"], "CERT-GW-B08-NIGHT-9")
        self.assertEqual(len(queried["corrections"]), 1)
        # 原回执里的计数与原因没有被证明改写
        self.assertEqual(queried["receipt"]["counts"]["accepted"], 0)
        self.assertEqual(queried["receipt"]["counts"]["expected"], 120)

        # 同一证明编号重复登记 -> 返回原证据，不重复生成更正
        replay_cert = self.night_certificate()
        self.assertTrue(replay_cert["replayed"])
        self.assertEqual(
            list_corrections({"application_no": "B08-NIGHT-001"})["total"], 1
        )

    def test_two_windows_same_bridge_have_independent_reasons_and_evidence(self):
        day = self.close_b08_day()
        night = self.close_b08_night()

        night_cert = self.night_certificate("CERT-NIGHT")
        day_cert = register_evidence({
            "证明编号": "CERT-DAY",
            "覆盖桥段": "B08",
            "采集时段": "2026-12-04 08:00~2026-12-04 20:00",
            "来源": "网关",
        })
        self.assertEqual(night_cert["application_no"], night["application_no"])
        self.assertEqual(day_cert["application_no"], day["application_no"])
        self.assertNotEqual(night_cert["window_no"], day_cert["window_no"])

        night_view = get_application("B08-NIGHT-001")
        day_view = get_application("B08-DAY-001")
        self.assertEqual(night_view["reason"], "未收到数据")
        self.assertEqual(day_view["reason"], "计划停采")
        self.assertEqual(len(night_view["late_evidence"]), 1)
        self.assertEqual(len(day_view["late_evidence"]), 1)
        # 白班计划停采窗口的迟到证明同样生成更正，但两张更正分属不同申请
        corr_night = {c["correction_no"] for c in night_view["corrections"]}
        corr_day = {c["correction_no"] for c in day_view["corrections"]}
        self.assertTrue(corr_night)
        self.assertTrue(corr_day)
        self.assertFalse(corr_night & corr_day)

    def test_nested_late_evidence_rejects_wrong_window(self):
        self.close_b08_day()
        self.close_b08_night()
        # 夜班时段的证明试图挂到白班申请 -> 409，且不得错挂
        with self.assertRaises(GapError) as ctx:
            attach_late_evidence_to_application("B08-DAY-001", {
                "证明编号": "CERT-WRONG",
                "覆盖桥段": "B08",
                "采集时段": "2026-12-04 20:00~2026-12-05 08:00",
            })
        self.assertEqual(ctx.exception.status_code, 409)
        day_view = get_application("B08-DAY-001")
        self.assertEqual(len(day_view["late_evidence"]), 0)

        # 正确时段的嵌套补登可以成功
        ok = attach_late_evidence_to_application("B08-NIGHT-001", {
            "证明编号": "CERT-NESTED-OK",
            "覆盖桥段": "B08",
            "采集时段": "2026-12-04 20:00~2026-12-05 08:00",
            "有效读数": 110,
        })
        self.assertEqual(ok["application_no"], "B08-NIGHT-001")
        self.assertTrue(ok["crossed_closing"])

    def test_evidence_without_matching_window_is_held_unattributed(self):
        result = register_evidence({
            "证明编号": "CERT-ORPHAN",
            "覆盖桥段": "B77",
            "采集时段": "2026-12-01 00:00~2026-12-01 08:00",
        })
        self.assertEqual(result["attribution"], "unmatched")
        self.assertIsNone(result["application_no"])


class CorrectionAndSnapshotTests(GapClosureBase):
    def _three_credentials(self):
        day = self.close_b08_day()
        night = self.close_b08_night()
        quality = self.close_b09_quality()
        return [day["application_no"], night["application_no"], quality["application_no"]]

    def test_coverage_denominator_excludes_planned_stop_keeps_missing_and_rejected(self):
        refs = self._three_credentials()
        snapshot = generate_snapshot({"operator": "值守-赵", "application_numbers": refs})

        # 应采分母 = 夜班 120（漏报保留）+ B09 30（质量全拒保留）；白班 200 排除
        self.assertEqual(snapshot["应采分母"], 150)
        self.assertEqual(snapshot["numerator"], 0)
        self.assertEqual(snapshot["coverage_rate"], 0.0)
        self.assertEqual(snapshot["覆盖率百分比"], "0.00%")
        self.assertEqual(snapshot["planned_stopped_excluded"], 1)
        self.assertEqual(snapshot["missing_report_kept"], 1)
        self.assertEqual(snapshot["quality_rejected_kept"], 1)
        self.assertEqual(snapshot["窗口应采数"], 2)
        self.assertEqual(snapshot["caliber"], "approved")
        self.assertEqual(set(snapshot["credential_refs"]), set(refs))

        by_app = {item["申请编号"]: item for item in snapshot["items"]}
        self.assertTrue(by_app["B08-DAY-001"]["应采分母排除"])
        self.assertEqual(by_app["B08-DAY-001"]["denominator_units"], 0)
        self.assertFalse(by_app["B08-NIGHT-001"]["应采分母排除"])
        self.assertEqual(by_app["B08-NIGHT-001"]["denominator_units"], 120)
        self.assertFalse(by_app["B09-QREJ-001"]["应采分母排除"])
        # 质量全拒明细携带所拒读数依据
        self.assertEqual(len(by_app["B09-QREJ-001"]["所拒读数依据"]), 2)

        # 快照已持久化，可凭编号重复查询
        fetched = get_snapshot(snapshot["snapshot_no"])
        self.assertEqual(fetched["snapshot_no"], snapshot["snapshot_no"])
        self.assertEqual(len(list_snapshots()["items"]), 1)

        # 不落库试算结果不带快照编号
        preview = compute_coverage({"application_numbers": refs})
        self.assertFalse(preview["persisted"])
        self.assertNotIn("snapshot_no", preview)
        self.assertEqual(preview["应采分母"], 150)

    def test_snapshot_scope_filter_by_bridge_and_period(self):
        self._three_credentials()
        b08 = generate_snapshot({"bridge": "B08", "operator": "值守-赵"})
        self.assertEqual(set(b08["credential_refs"]), {"B08-DAY-001", "B08-NIGHT-001"})
        self.assertEqual(b08["应采分母"], 120)  # 白班排除，仅夜班 120

        night_only = generate_snapshot({
            "bridge": "B08",
            "period_start": "2026-12-04 20:00:00",
            "period_end": "2026-12-05 08:00:00",
        })
        self.assertEqual(night_only["credential_refs"], ["B08-NIGHT-001"])
        self.assertEqual(night_only["应采分母"], 120)

    def test_snapshot_with_unknown_credentials_raises_404(self):
        with self.assertRaises(GapError) as ctx:
            generate_snapshot({"application_numbers": ["NO-SUCH-APP"]})
        self.assertEqual(ctx.exception.status_code, 404)

    def test_uphold_caliber_keeps_approved_snapshot_and_receipt(self):
        refs = self._three_credentials()
        self.night_certificate()
        snapshot = generate_snapshot({"application_numbers": refs, "operator": "值守-赵"})
        self.assertEqual(snapshot["待办更正"], 1)
        self.assertEqual(snapshot["应采分母"], 150)

        correction_no = list_corrections({"status": "待处理"})["items"][0]["correction_no"]
        resolved = resolve_correction(correction_no, {
            "decision": "采用已核准口径", "operator": "负责人-周", "note": "证明时段无误，但维持首次核准口径"
        })
        self.assertEqual(resolved["status"], "已核准口径")
        self.assertEqual(resolved["resolution"]["decision"], "uphold_caliber")

        # 再次按同决定处理是幂等的；改用不同决定则冲突
        again = resolve_correction(correction_no, {"decision": "uphold_caliber"})
        self.assertTrue(again["replayed"])
        with self.assertRaises(GapError) as ctx:
            resolve_correction(correction_no, {"decision": "apply"})
        self.assertEqual(ctx.exception.status_code, 409)

        # 新的核准口径快照数字不变，原回执不变
        fresh = generate_snapshot({"application_numbers": refs})
        self.assertEqual(fresh["应采分母"], 150)
        self.assertEqual(fresh["实际覆盖"], 0)
        night = get_application("B08-NIGHT-001")
        self.assertEqual(night["reason"], "未收到数据")
        self.assertEqual(night["receipt"]["counts"]["accepted"], 0)
        self.assertEqual(list_corrections({"status": "待处理"})["total"], 0)

    def test_apply_correction_creates_new_version_snapshot_and_keeps_receipt(self):
        night = self.close_b08_night()
        cert = self.night_certificate("CERT-LATE-118", **{"有效读数": 118})
        correction_no = cert["correction"]["correction_no"]

        approved = generate_snapshot({"application_numbers": ["B08-NIGHT-001"]})
        self.assertEqual(approved["caliber"], "approved")
        self.assertEqual(approved["应采分母"], 120)
        self.assertEqual(approved["实际覆盖"], 0)

        applied = resolve_correction(correction_no, {
            "decision": "apply_correction", "operator": "负责人-周",
        })
        self.assertEqual(applied["status"], "已更正")
        new_snapshot_no = applied["new_snapshot_no"]
        self.assertTrue(new_snapshot_no)
        corrected = get_snapshot(new_snapshot_no)
        self.assertEqual(corrected["caliber"], "corrected")
        self.assertEqual(corrected["应采分母"], 120)  # 分母口径不变
        self.assertEqual(corrected["实际覆盖"], 118)   # 迟到证明核准的有效读数进入新版本
        self.assertEqual(corrected["coverage_percent"], 98.33)
        self.assertEqual(corrected["items"][0]["adjustments"][0]["correction_no"], correction_no)

        # 原回执仍是首次办结口径，没有被默默覆盖
        original = get_application("B08-NIGHT-001")
        self.assertEqual(original["receipt_no"], night["receipt_no"])
        self.assertEqual(original["reason"], "未收到数据")
        self.assertEqual(original["receipt"]["counts"]["accepted"], 0)
        self.assertEqual(original["caliber_version"], "v1")
        # 旧的已核准快照仍然可查且数字未变
        old = get_snapshot(approved["snapshot_no"])
        self.assertEqual(old["实际覆盖"], 0)
        self.assertEqual(old["caliber"], "approved")

    def test_reject_correction(self):
        self.close_b08_night()
        cert = self.night_certificate("CERT-REJECT")
        result = resolve_correction(cert["correction"]["correction_no"], {
            "decision": "驳回", "operator": "负责人-周", "note": "证明采集时段存疑"
        })
        self.assertEqual(result["status"], "已驳回")
        self.assertEqual(list_corrections({"status": "待处理"})["total"], 0)


class WindowRegistryAndOverviewTests(GapClosureBase):
    def test_register_window_idempotent_by_coordinates(self):
        w1 = register_window({
            "window_no": "B08-NIGHT-W", "bridge": "B08",
            "period_start": "2026-12-04 20:00:00", "period_end": "2026-12-05 08:00:00",
            "period_label": "B08 夜班",
        })
        w2 = register_window({
            "window_no": "B08-NIGHT-W", "bridge": "B08",
            "period_start": "2026-12-04 20:00:00", "period_end": "2026-12-05 08:00:00",
        })
        self.assertEqual(w1["window_no"], w2["window_no"])
        self.assertEqual(len(list_windows()), 1)

    def test_overview_counts(self):
        self.close_b08_day()
        self.close_b08_night()
        self.close_b09_quality()
        self.night_certificate()
        stats = overview()
        self.assertEqual(stats["applications"], 3)
        self.assertEqual(stats["windows"], 3)
        self.assertEqual(stats["late_certificates"], 1)
        self.assertEqual(stats["pending_corrections"], 1)
        self.assertEqual(stats["by_reason"][REASON_PLANNED], 1)
        self.assertEqual(stats["by_reason"][REASON_NO_DATA], 1)
        self.assertEqual(stats["by_reason"][REASON_QUALITY], 1)


class RouterWiringTests(unittest.TestCase):
    """路由层装配：多组前缀与通用资源路由共存，OpenAPI 能生成。"""

    def test_routers_expose_expected_paths(self):
        from app.gap_closure import gap_routers

        paths = set()
        for router in gap_routers:
            for route in router.routes:
                path = getattr(route, "path", None)
                if path:
                    paths.add(path)
        self.assertIn("/api/gap-closure/applications", paths)
        self.assertIn("/api/gap-closure/applications/{application_no}", paths)
        self.assertIn("/api/gap-closure/evidence", paths)
        self.assertIn("/api/gap-closure/corrections/{correction_no}/resolve", paths)
        self.assertIn("/api/gap-closure/snapshots", paths)
        self.assertIn("/api/gap_close/applications", paths)
        self.assertIn("/api/gap/applications", paths)

    def test_main_app_openapi_contains_gap_contracts(self):
        from app.main import app

        spec = app.openapi()
        paths = spec["paths"]
        for expected in (
            "/api/gap-closure/applications",
            "/api/gap-closure/applications/{application_no}",
            "/api/gap-closure/evidence",
            "/api/gap-closure/corrections/{correction_no}/resolve",
            "/api/gap-closure/snapshots",
            "/api/gap_close/applications",
            "/api/coverage/snapshots",
            "/api/stats/gap-coverage-snapshots",
            # 既有通用资源契约仍然存在
            "/api/{module}",
            "/api/{module}/{entry_id}",
        ):
            self.assertIn(expected, paths, f"缺少路由 {expected}")


if __name__ == "__main__":
    unittest.main()
