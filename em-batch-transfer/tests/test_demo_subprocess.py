"""把 demo/demo.py 作为真实子进程完整复跑一遍，校验退出码与通过标记。

这是“可复跑测试”的端到端兜底：它会真正拉起四个进程、注入丢响应、
杀掉并重启站点与运营员，最后核对全部断言。
"""
from __future__ import annotations

import os
import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class DemoSubprocessTest(unittest.TestCase):
    def test_demo_script_passes(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, "-u", str(ROOT / "demo" / "demo.py"), "--ephemeral"],
            cwd=str(ROOT), env=env, capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=300,
        )
        output = proc.stdout + "\n" + proc.stderr
        if proc.returncode != 0 or "DEMO_RESULT=PASS" not in proc.stdout:
            # 打印尾部便于定位
            self.fail(f"演示失败 rc={proc.returncode}\n----- 输出尾部 -----\n{output[-8000:]}")
        self.assertIn("DEMO_RESULT=PASS", proc.stdout)
        # 关键剧情必须出现在输出中
        for marker in ("响应丢失但站端承诺已生效", "运营员重启后订单与每站阶段持久化",
                       "晚到的 S3 commit 被 released 栅栏拒绝",
                       "T-2026-001 = COMPLETED", "T-2026-002 = CANCELED",
                       "T-2026-003 = REJECTED"):
            self.assertIn(marker, proc.stdout, msg=f"演示缺少关键验证：{marker}")


class PackageDemoSubprocessTest(unittest.TestCase):
    """把 demo/demo_packages.py 作为真实子进程完整复跑（站端/运营端独立进程与重启）。"""

    def test_package_demo_script_passes(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, "-u", str(ROOT / "demo" / "demo_packages.py")],
            cwd=str(ROOT), env=env, capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=300,
        )
        output = proc.stdout + "\n" + proc.stderr
        if proc.returncode != 0 or "DEMO_RESULT=PASS" not in proc.stdout:
            self.fail(f"结果包演示失败 rc={proc.returncode}\n----- 输出尾部 -----\n"
                      f"{output[-8000:]}")
        self.assertIn("DEMO_RESULT=PASS", proc.stdout)
        for marker in ("待确认校准返回等待", "引用不存在来源明确报错而非等待",
                       "同一原始版本多路径进入只交付一份",
                       "影响沿包间引用传递 -> 二级包停止交付",
                       "断联时新发布返回等待", "运营端重启后撤回仍生效"):
            self.assertIn(marker, proc.stdout, msg=f"演示缺少关键验证：{marker}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
