"""Tests for scripts/check_run.py and scripts/summarize_results.py using small fake run folders.

Each fixture is a run folder like run_experiments.sh writes (server/ + worker_1..4/),
built in a temporary directory, either correct or deliberately broken.

Run from the project root:  python -m unittest discover -s tests -v
"""
import contextlib
import csv
import io
import subprocess
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from support import ROOT, config

sys.path.insert(0, str(ROOT / "scripts"))
import check_run          # noqa: E402
import summarize_results  # noqa: E402

def read_rows(path):
    with Path(path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


HEADER = ["ts_us", "node", "event", "msg_type", "task_id", "worker_id", "attempt", "bytes", "note"]


class FakeRun:
    """Builds a run folder. By default: 4 workers, every task accepted once, no faults."""

    def __init__(self, base, name="baseline_x_seed1"):
        self.dir = Path(base) / name
        self.server_rows = []
        self.worker_rows = {w: [] for w in range(1, 5)}
        self.ts = 1_000_000
        self.extra_files = {}

    def tick(self):
        self.ts += 100
        return self.ts

    def srv(self, event, msg="", task="", worker="", attempt="", note=""):
        self.server_rows.append([self.tick(), "server", event, msg, task, worker, attempt, "", note])

    def wrk(self, wid, event, msg="", task="", attempt="", note=""):
        self.worker_rows[wid].append([self.tick(), f"worker_{wid}", event, msg, task, wid, attempt, "", note])

    def standard(self, skip_tasks=(), workers=4):
        for wid in range(1, workers + 1):
            self.srv("SEND", "JOIN_ACK", 0, wid, 0)
            self.wrk(wid, "STATE", note="REGISTERED")
        for task in range(config.NUM_TASKS):
            if task in skip_tasks:
                continue
            wid = task % workers + 1
            self.dispatch(task, wid, 1)
            self.accept(task, wid, 1)
        self.srv("STATE", note="COMPLETE")
        return self

    def dispatch(self, task, wid, attempt):
        self.srv("SEND", "TASK_DISPATCH", task, wid, attempt)
        self.wrk(wid, "RECV", "TASK_DISPATCH", task, attempt)

    def accept(self, task, wid, attempt, compute=True):
        if compute:
            self.wrk(wid, "STATE", task=task, attempt=attempt,
                     note="TASK_DONE;found=1;nonce=5;compute_ms=1.000;idle_ms=0.500")
        self.wrk(wid, "SEND", "TASK_RESULT", task, attempt)
        self.srv("RECV", "TASK_RESULT", task, wid, attempt)
        self.srv("STATE", task=task, worker=wid, attempt=attempt, note="RESULT;found=1;nonce=5")

    def write(self):
        (self.dir / "server").mkdir(parents=True)
        with (self.dir / "server" / "server_packets.csv").open("w", newline="") as f:
            csv.writer(f).writerows([HEADER] + self.server_rows)
        for wid, rows in self.worker_rows.items():
            if not rows:
                continue
            folder = self.dir / f"worker_{wid}"
            folder.mkdir()
            with (folder / f"worker_{100 + wid}.csv").open("w", newline="") as f:
                csv.writer(f).writerows([HEADER] + rows)
            (folder / f"worker_{100 + wid}_summary.csv").write_text(
                "worker,worker_id,stop_reason,compute_ms\nworker_x,%d,idle timeout,1.0\n" % wid)
        for name, text in self.extra_files.items():
            (self.dir / name).write_text(text)
        return self.dir


class CheckRunTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def run_check(self, fake, scenario="baseline", **kw):
        return check_run.check(fake.write(), scenario=scenario, run="1", seed="1", **kw)

    def assertPass(self, metrics):
        self.assertEqual(metrics["status"], "PASS", metrics["note"])

    def assertFail(self, metrics, text):
        self.assertEqual(metrics["status"], "FAIL")
        self.assertIn(text, metrics["note"])


class ExactlyOnce(CheckRunTestCase):
    def test_correct_run_passes(self):
        m = self.run_check(FakeRun(self.tmp.name).standard())
        self.assertPass(m)
        self.assertEqual((m["tasks_done"], m["workers_seen"], m["executions"]), (config.NUM_TASKS, 4, config.NUM_TASKS))
        self.assertEqual(m["worker_compute_time_ms"], config.NUM_TASKS * 1.0)
        self.assertEqual(m["worker_idle_time_ms"], config.NUM_TASKS * 0.5)

    def test_missing_task_fails(self):
        m = self.run_check(FakeRun(self.tmp.name).standard(skip_tasks={17}))
        self.assertFail(m, f"1 of {config.NUM_TASKS} tasks not done")
        self.assertEqual(m["missing_task_ids"], [17])

    def test_task_accepted_twice_fails(self):
        fake = FakeRun(self.tmp.name).standard()
        fake.srv("STATE", task=17, worker=2, attempt=1, note="RESULT;found=1;nonce=5")
        m = self.run_check(fake)
        self.assertFail(m, "accepted more than once: [17]")

    def test_runner_timeout_note_fails(self):
        m = self.run_check(FakeRun(self.tmp.name).standard(), note="timeout after 120s")
        self.assertFail(m, "timeout after 120s")

    def test_no_server_log_fails(self):
        fake = FakeRun(self.tmp.name)
        fake.dir.mkdir(parents=True)
        m = check_run.check(fake.dir, scenario="baseline")
        self.assertFail(m, "no server log found")


class Workers(CheckRunTestCase):
    def test_worker_summary_files_are_not_read_as_packet_logs(self):
        fake = FakeRun(self.tmp.name).standard()
        run_dir = fake.write()
        server_log, workers = check_run.find_logs(run_dir)
        self.assertEqual(server_log.name, "server_packets.csv")
        self.assertEqual(len(workers), 4)
        self.assertFalse(any(p.name.endswith("_summary.csv") for p in workers))

    def test_csv_is_preferred_over_text_log_for_the_same_worker(self):
        fake = FakeRun(self.tmp.name).standard()
        run_dir = fake.write()
        (run_dir / "worker_1" / "worker_101.log").write_text("2026-01-01 00:00:00,000 | START\n")
        _, workers = check_run.find_logs(run_dir)
        self.assertEqual([p.suffix for p in workers], [".csv"] * 4)

    def test_three_workers_fail_the_expected_count(self):
        m = self.run_check(FakeRun(self.tmp.name).standard(workers=3))
        self.assertFail(m, "3 workers registered, expected 4")
        self.assertIn("3 worker logs found", m["note"])

    def test_registered_worker_that_did_nothing_fails(self):
        fake = FakeRun(self.tmp.name)
        for wid in range(1, 5):
            fake.srv("SEND", "JOIN_ACK", 0, wid, 0)
            fake.wrk(wid, "STATE", note="REGISTERED")
        for task in range(config.NUM_TASKS):
            wid = task % 3 + 1
            fake.dispatch(task, wid, 1)
            fake.accept(task, wid, 1)
        m = self.run_check(fake)
        self.assertFail(m, "workers with no accepted result: [4]")

    def test_expected_worker_count_is_configurable(self):
        m = self.run_check(FakeRun(self.tmp.name).standard(workers=3), expected_workers=3)
        self.assertPass(m)


class Scenarios(CheckRunTestCase):
    def crash_run(self, rescued=True):
        fake = FakeRun(self.tmp.name, "crash_x_seed1")
        for wid in range(1, 5):
            fake.srv("SEND", "JOIN_ACK", 0, wid, 0)
            fake.wrk(wid, "STATE", note="REGISTERED")
        for task in range(config.NUM_TASKS):
            wid = task % 4 + 1
            fake.dispatch(task, wid, 1)
            if task == 501:                              # worker 2 dies holding task 501
                if rescued:
                    fake.srv("STATE", task=task, worker=3, attempt=2, note="REASSIGN")
                    fake.dispatch(task, 3, 2)
                    fake.accept(task, 3, 2)
                else:
                    fake.accept(task, wid, 1)
                continue
            fake.accept(task, wid, 1)
        fake.extra_files["crash.txt"] = "2026-12-26 01:11:16 kill -9 worker_2 (pid 102) after 500 results\n"
        return fake

    def test_crash_with_reassignment_to_another_worker_passes(self):
        m = self.run_check(self.crash_run(), scenario="crash")
        self.assertPass(m)
        self.assertEqual(m["killed_worker"], 2)
        self.assertEqual(m["tasks_moved_from_killed_worker"], [501])
        self.assertEqual(m["reassigned_task_count"], 1)

    def test_crash_without_reassignment_fails(self):
        m = self.run_check(self.crash_run(rescued=False), scenario="crash")
        self.assertFail(m, "no task of killed worker 2 was reassigned")

    def test_crash_without_crash_record_fails(self):
        fake = self.crash_run()
        fake.extra_files.clear()
        m = self.run_check(fake, scenario="crash")
        self.assertFail(m, "killed worker is unknown")

    def test_baseline_with_reassignment_or_duplicate_fails(self):
        fake = self.crash_run()
        fake.extra_files.clear()
        fake.srv("STATE", task=3, worker=4, attempt=1, note="DUPLICATE_RESULT")
        m = self.run_check(fake, scenario="baseline")
        self.assertFail(m, "1 tasks reassigned without faults")
        self.assertIn("1 duplicate results without faults", m["note"])

    def test_baseline_with_duplicate_execution_fails(self):
        fake = FakeRun(self.tmp.name).standard()
        fake.wrk(1, "STATE", task=0, attempt=1, note="TASK_DONE;found=1;nonce=5;compute_ms=1;idle_ms=0")
        m = self.run_check(fake, scenario="baseline")
        self.assertFail(m, f"{config.NUM_TASKS + 1} executions")

    def test_loss_with_retransmission_and_dropped_duplicate_passes(self):
        fake = FakeRun(self.tmp.name, "loss10_x_seed1").standard()
        fake.wrk(1, "STATE", task=0, attempt=1, note="RETRANSMIT;try=2;rto_ms=600.0")
        fake.srv("STATE", task=0, worker=1, attempt=1, note="DUPLICATE_RESULT")
        m = self.run_check(fake, scenario="loss10")
        self.assertPass(m)
        self.assertEqual((m["retransmissions"], m["duplicate_results_dropped"]), (1, 1))

    def test_loss_without_any_recovery_fails(self):
        m = self.run_check(FakeRun(self.tmp.name, "loss10_x_seed1").standard(), scenario="loss10")
        self.assertFail(m, "no retransmission or reassignment")

    def test_loss0_is_treated_like_baseline(self):
        fake = FakeRun(self.tmp.name, "loss0_x_seed1").standard()
        fake.srv("STATE", task=3, worker=4, attempt=1, note="DUPLICATE_RESULT")
        self.assertFail(self.run_check(fake, scenario="loss0"), "duplicate results without faults")

    def test_delay_with_give_up_fails(self):
        fake = FakeRun(self.tmp.name, "delay150_x_seed1").standard()
        fake.wrk(2, "STATE", task=1, attempt=1, note="GIVE_UP;tries=5")
        self.assertFail(self.run_check(fake, scenario="delay150"), "given up under delay")

    def test_more_than_max_tries_fails(self):
        fake = FakeRun(self.tmp.name, "loss20_x_seed1").standard()
        fake.wrk(2, "STATE", task=1, attempt=1,
                 note=f"RETRANSMIT;try={config.RESULT_MAX_TRIES + 1};rto_ms=2000.0")
        self.assertFail(self.run_check(fake, scenario="loss20"), "limit")


class TextLogFallback(CheckRunTestCase):
    def test_server_text_log_only(self):
        lines = []
        for wid in range(1, 5):
            lines.append(f"2026-12-26 01:00:00,{wid:03d} | SEND | JOIN_ACK | peer=x | worker={wid} | task=0 | bytes=16")
        for task in range(config.NUM_TASKS):
            wid = task % 4 + 1
            lines.append(f"2026-12-26 01:00:01,000 | SEND | TASK_DISPATCH | peer=x | worker={wid} | task={task} | bytes=33 | attempt=1 | frag=0/1")
            lines.append(f"2026-12-26 01:00:01,500 | RESULT | task={task} | worker={wid} | found=1 | nonce=5 | completed=1/1000")
        lines.append("2026-12-26 01:00:02,000 | COMPLETE | tasks=1000 | workers=4 | elapsed_seconds=0.750")
        run_dir = Path(self.tmp.name) / "old_run"
        (run_dir / "server").mkdir(parents=True)
        (run_dir / "server" / "server.log").write_text("\n".join(lines) + "\n")
        m = check_run.check(run_dir, scenario="baseline")
        self.assertEqual(m["tasks_done"], config.NUM_TASKS)
        self.assertEqual(m["total_completion_time_ms"], 750.0)
        self.assertTrue(m["exactly_once"])
        self.assertEqual(m["workers_registered"], [1, 2, 3, 4])


class CommandLine(CheckRunTestCase):
    def test_exit_codes_metrics_file_and_summary_row(self):
        good = FakeRun(self.tmp.name, "good_seed1").standard().write()
        bad = FakeRun(self.tmp.name, "bad_seed1").standard(skip_tasks={5}).write()
        summary = Path(self.tmp.name) / "summary.csv"
        script = str(ROOT / "scripts" / "check_run.py")
        ok = subprocess.run([sys.executable, script, str(good), "--scenario", "baseline",
                             "--seed", "1", "--summary", str(summary)], capture_output=True, text=True)
        fail = subprocess.run([sys.executable, script, str(bad), "--scenario", "baseline",
                               "--seed", "1", "--summary", str(summary)], capture_output=True, text=True)
        self.assertEqual((ok.returncode, fail.returncode), (0, 1))
        self.assertTrue((good / "metrics.json").exists())
        rows = read_rows(summary)
        self.assertEqual([r["status"] for r in rows], ["PASS", "FAIL"])
        self.assertEqual(list(rows[0])[:8], ["scenario", "run", "seed", "total_completion_time_ms",
                                             "reassigned_task_count", "duplicate_results_dropped",
                                             "worker_idle_time_ms", "tasks_done"])


class Summarize(unittest.TestCase):
    def test_min_median_max_per_scenario(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.csv"
            fields = ["scenario", "status", "total_completion_time_ms", "reassigned_task_count", "tasks_done"]
            rows = [("baseline", "PASS", 100, 0, 1000), ("baseline", "PASS", 300, 0, 1000),
                    ("baseline", "PASS", 200, 0, 1000), ("loss10", "PASS", 900, 4, 1000),
                    ("loss10", "FAIL", 1100, 8, 999)]
            with path.open("w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(fields)
                writer.writerows(rows)
            with contextlib.redirect_stdout(io.StringIO()) as out, \
                    unittest.mock.patch.object(sys, "argv", ["summarize_results.py", str(path)]):
                summarize_results.main()
            stats = {(r["scenario"], r["metric"]): r
                     for r in read_rows(Path(tmp) / "summary_stats.csv")}
        base = stats[("baseline", "total_completion_time_ms")]
        self.assertEqual((float(base["min"]), float(base["median"]), float(base["max"])), (100, 200, 300))
        self.assertEqual((base["runs"], base["passed"]), ("3", "3"))
        loss = stats[("loss10", "reassigned_task_count")]
        self.assertEqual((float(loss["median"]), loss["passed"]), (6.0, "1"))
        self.assertIn("loss10: 2 runs, 1 PASS", out.getvalue())

    def test_empty_metric_cells_are_skipped(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "s.csv"
            path.write_text("scenario,status,total_completion_time_ms\ncrash,FAIL,\ncrash,PASS,700\n")
            with contextlib.redirect_stdout(io.StringIO()), \
                    unittest.mock.patch.object(sys, "argv", ["summarize_results.py", str(path)]):
                summarize_results.main()
            [row] = read_rows(Path(tmp) / "s_stats.csv")
        self.assertEqual((row["runs"], row["min"], row["max"]), ("1", "700.0", "700.0"))

if __name__ == "__main__":
    unittest.main()
