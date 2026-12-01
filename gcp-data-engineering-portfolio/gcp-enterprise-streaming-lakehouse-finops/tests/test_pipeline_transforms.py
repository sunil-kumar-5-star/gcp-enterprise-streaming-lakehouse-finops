import unittest
from dataflow.streaming_pipeline import hash_pii, validate_and_enrich_event


class TestDataflowTransforms(unittest.TestCase):
    def test_valid_event_hashes_pii_and_enriches(self):
        raw = b'{"event_id":"e-1","event_ts":"2026-12-01T10:00:00Z","region":"US","customer_email":"Jane.Doe@Corp.com","amount_usd":149.99}'
        ok, res = validate_and_enrich_event(raw)
        self.assertTrue(ok)
        self.assertEqual(res["event_id"], "e-1")
        self.assertNotIn("customer_email", res)
        self.assertEqual(res["customer_email_hash"], hash_pii("jane.doe@corp.com"))
        self.assertEqual(res["amount_usd"], 149.99)

    def test_poison_pill_routes_to_dlq(self):
        bad_json = b"{broken_json"
        ok1, res1 = validate_and_enrich_event(bad_json)
        self.assertFalse(ok1)
        self.assertIn("MALFORMED_JSON", res1["dlq_reason"])

        neg_amt = b'{"event_id":"e-2","event_ts":"2026-12-01T10:00:00Z","region":"EMEA","customer_email":"a@b.com","amount_usd":-10}'
        ok2, res2 = validate_and_enrich_event(neg_amt)
        self.assertFalse(ok2)
        self.assertIn("NEGATIVE_AMOUNT", res2["dlq_reason"])


if __name__ == "__main__":
    unittest.main()
