"""在独立目录验证光盘节点的两套停机脚本。只给本测试的子进程发信号。"""

import os
from pathlib import Path
import signal
import subprocess
import tempfile
import threading
import time
import unittest


ROOT = Path(__file__).resolve().parents[2]
SERVER = Path(os.environ.get("BUILD_DIR", ROOT / "build")) / "optical_node_server"


class OpticalStopTest(unittest.TestCase):
    def test_demo(self):
        self.check_stop(["bash", "scripts/start_demo_stack.sh", "stop"])

    def test_data_nodes(self):
        self.check_stop(["bash", "scripts/deploy/stop_data_nodes.sh"])

    def check_stop(self, command):
        tmp = tempfile.TemporaryDirectory(prefix="zb-optical-stop-")
        self.addCleanup(tmp.cleanup)
        work = Path(tmp.name)
        pid_file = work / "pids/optical_node.pid"
        pid_file.parent.mkdir()
        log = work / "logs/optical_node.log"
        log.parent.mkdir()
        config = work / "optical_node.conf"
        config.write_text(f"OPTICAL_ARCHIVE_ROOT={work}/archive\nOPTICAL_NODE_SCHEDULER_ADDRESS=\n")
        # 即使 restart 错误地继续启动，也不能触及已有部署。
        env = dict(os.environ, RUN_DIR=str(work), ROLE_DIR=str(work), PID_DIR=str(pid_file.parent),
                   LOG_DIR=str(log.parent), MOUNT_POINT=str(work / "absent"), BUILD_DIR=str(work / "empty"))

        def run(args, timeout):
            return subprocess.run(args, cwd=ROOT, timeout=15, capture_output=True, text=True,
                                  env=dict(env, OPTICAL_NODE_STOP_TIMEOUT_SEC=str(timeout)))

        with log.open("w") as out:
            node = subprocess.Popen([SERVER, f"--config={config}", "--port=0"], stdout=out, stderr=out)
        try:
            pid_file.write_text(f"{node.pid}\n")
            deadline = time.monotonic() + 10
            while "is serving" not in log.read_text():
                if node.poll() is not None or time.monotonic() >= deadline:
                    self.fail(log.read_text())
                time.sleep(0.05)

            node.send_signal(signal.SIGSTOP)
            self.assertTrue(os.WIFSTOPPED(os.waitpid(node.pid, os.WUNTRACED)[1]))
            first = run(command[:-1] + ["restart"] if command[-1] == "stop" else command, 1)
            self.assertNotEqual(first.returncode, 0)
            self.assertIn("still running", first.stderr)
            self.assertNotIn("[STOP]", first.stdout)
            self.assertNotIn("missing executable", first.stdout)
            self.assertEqual(pid_file.read_text().strip(), str(node.pid))
            self.assertIsNone(node.poll())

            # 第二次停机时延迟恢复进程，覆盖原来一秒后强杀的路径。
            resume = threading.Timer(1.5, node.send_signal, args=(signal.SIGCONT,))
            resume.start()
            try:
                second = run(command, 10)
                self.assertEqual(second.returncode, 0, second.stderr)
                self.assertEqual(node.poll(), 0)
            finally:
                resume.join()
            self.assertFalse(pid_file.exists())
            self.assertGreater((work / "archive/log/runtime_state_snapshot").stat().st_size, 0)
            self.assertEqual(run(command, 10).returncode, 0)
        finally:
            if node.poll() is None:
                node.kill()
                node.wait()


if __name__ == "__main__":
    unittest.main()
