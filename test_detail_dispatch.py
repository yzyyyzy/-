import sqlite3
import unittest
from collections import Counter
from datetime import datetime, timedelta
from unittest.mock import patch

import monitor


BASE = datetime(2026, 12, 3, 15)
CHANNELS = {key: ({"id": source}, {}) for key, source in (
    ("fj-buy", "fj-gg"), ("fj-correct", "fj-gg"), ("fresh", "healthy"),
    ("history", "history"), ("review", "review"), ("attachment", "attachment"),
)}


def fixture():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE detail_jobs (channel, url, data, priority, first_found, next_try,
                attempts, error, PRIMARY KEY(channel,url))""")
    return db


def add(db, channel, identifier, priority, due, attempts=0, first=None):
    db.execute("INSERT INTO detail_jobs VALUES (?,?,?,?,?,?,?,NULL)", (
        channel, str(identifier), '{"attachment_check":true}' if channel == "attachment" else "{}",
        priority, (first or due).isoformat(), due.isoformat(), attempts))


def simulate(module):
    durations = {"fj-buy": 8, "fj-correct": 8, "fresh": 1, "history": 2, "review": 5, "attachment": 6}
    active, started, completed, occupied, wait = {}, Counter(), Counter(), Counter(), {}
    turn = 0
    with fixture() as db:
        for slot in range(18):
            add(db, "fj-buy" if slot % 2 else "fj-correct", slot, 0, BASE - timedelta(seconds=600), 10)
            add(db, "review", slot, 2, BASE - timedelta(seconds=200))
        for slot in range(8):
            add(db, "history", slot, 1, BASE, first=BASE - timedelta(seconds=190))
            add(db, "attachment", slot, 2, BASE, first=BASE - timedelta(seconds=180))
        for tick in range(48):
            at = BASE + timedelta(seconds=tick * 15)
            for key, (end, job) in list(active.items()):
                if end != tick:
                    continue
                active.pop(key)
                if key[0].startswith("fj-"):
                    if tick < 32:
                        db.execute("UPDATE detail_jobs SET attempts=attempts+1,next_try=? WHERE channel=? AND url=?",
                                   ((at + timedelta(seconds=180)).isoformat(), *key))
                        continue
                db.execute("DELETE FROM detail_jobs WHERE channel=? AND url=?", key)
                completed[key[0]] += 1
            if tick % 2 == 0:
                add(db, "fresh", tick, 0, at)
            running = {key: (None, row["priority"]) for key, (_, row) in active.items()}
            retries = Counter(CHANNELS[key[0]][0]["id"] for key, (_, row) in active.items()
                              if row["attempts"] >= 2)
            options = dict(turn=turn, active_retries=retries) if hasattr(module, "DETAIL_SLOTS") else {}
            with patch.object(module, "stamp", return_value=at.isoformat()), patch.object(module, "now", return_value=at):
                for key, row in module.ready_details(db, CHANNELS, running, **options):
                    phase = monitor.observation.phase_for_detail(row["priority"], key[0] == "attachment")
                    if phase in monitor.BACKGROUND_PHASES:
                        turn = (monitor.BACKGROUND_PHASES.index(phase) + 1) % 3
                    active[key] = tick + durations[key[0]], row
                    started[key[0]] += 1
                    wait.setdefault(key[0], []).append(int((at - datetime.fromisoformat(row["next_try"])).total_seconds()))
            assert len(active) <= 4 and sum(row["priority"] > 0 for _, row in active.values()) <= 2
            occupied.update(key[0] for key in active)
        return dict(started=dict(started), completed=dict(completed), occupied_slot_ticks=dict(occupied),
                    longest_due_wait_seconds={key: max(values) for key, values in wait.items()},
                    remaining=db.execute("SELECT count(*) FROM detail_jobs").fetchone()[0])


class DetailDispatchTests(unittest.TestCase):
    def test_same_load_completes_all_healthy_and_all_background_categories(self):
        result = simulate(monitor)
        self.assertEqual(result["completed"]["fresh"], 24)
        self.assertLessEqual(result["longest_due_wait_seconds"]["fresh"], 30)
        for key in ("history", "review", "attachment", "fj-buy", "fj-correct"):
            self.assertGreater(result["completed"][key], 0)

    @patch.object(monitor, "stamp", return_value=BASE.isoformat())
    @patch.object(monitor, "now", return_value=BASE)
    def test_retries_share_one_limit_across_channels_and_can_use_slack(self, *_):
        with fixture() as db:
            for key in ("fj-buy", "fj-correct"):
                add(db, key, key, 0, BASE, 10)
            self.assertEqual(len(monitor.ready_details(db, CHANNELS, {})), 2)
            add(db, "fresh", "new", 0, BASE)
            jobs = monitor.ready_details(db, CHANNELS, {})
            self.assertEqual(jobs[0][0], ("fresh", "new"))
            self.assertEqual(len(jobs), 2)
            self.assertEqual([key for key, _ in monitor.ready_details(
                db, CHANNELS, {jobs[1][0]: (None, 0)}, active_retries={"fj-gg": 1}
            )], [("fresh", "new")])

    @patch.object(monitor, "stamp", return_value=BASE.isoformat())
    @patch.object(monitor, "now", return_value=BASE)
    def test_aged_attachment_gets_one_opportunity_under_saturated_fresh_queue(self, *_):
        with fixture() as db:
            for slot in range(8):
                add(db, "fresh", slot, 0, BASE)
            add(db, "attachment", "pdf", 2, BASE - timedelta(minutes=6))
            jobs = monitor.ready_details(db, CHANNELS, {("fresh", "0"): (None, 0)})
            self.assertEqual([key[0] for key, _ in jobs], ["fresh", "fresh", "attachment"])
            add(db, "fj-buy", "future", 0, BASE + timedelta(minutes=1), 10)
            self.assertEqual(monitor.due_live_channels(db, BASE.isoformat()), {"fresh"})
