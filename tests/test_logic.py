import unittest
from app.logic import initial_record, next_action, public_job, retry_allowed, MAX_RETRIES


class JobLogicTests(unittest.TestCase):
    def test_initial_job_is_queued(self):
        record = initial_record("id-1", "Generate report")
        self.assertEqual(record["status"], "queued")
        self.assertEqual(record["attempts"], "0")

    def test_initial_timestamps_exist(self):
        record = initial_record("id-1", "Generate report")
        self.assertIn("+00:00", record["created_at"])
        self.assertEqual(record["created_at"], record["updated_at"])

    def test_none_succeeds(self):
        self.assertEqual(next_action("none", 0), "complete")

    def test_one_failure_then_success(self):
        self.assertEqual(next_action("once", 0), "fail")
        self.assertEqual(next_action("once", 1), "complete")

    def test_always_fails(self):
        for attempt in range(3):
            self.assertEqual(next_action("always", attempt), "fail")

    def test_exactly_two_retries(self):
        self.assertEqual(MAX_RETRIES, 2)
        self.assertTrue(retry_allowed(0))
        self.assertTrue(retry_allowed(1))
        self.assertFalse(retry_allowed(2))

    def test_no_negative_retry_after_limit(self):
        self.assertFalse(retry_allowed(500))

    def test_public_job_has_numeric_attempts(self):
        job = public_job(initial_record("id-1", "Report"))
        self.assertEqual(job["attempts"], 0)
        self.assertIsNone(job["result"])
        self.assertIsNone(job["error"])

    def test_completed_job_result_visible(self):
        record = initial_record("id-1", "Report")
        record["status"] = "completed"
        record["attempts"] = "1"
        record["result"] = "Processed: Report"
        job = public_job(record)
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["result"], "Processed: Report")

    def test_failed_job_error_visible(self):
        record = initial_record("id-1", "Report")
        record["status"] = "failed"
        record["error"] = "intentional demo processing failure"
        self.assertIn("failure", public_job(record)["error"])


if __name__ == "__main__":
    unittest.main()
