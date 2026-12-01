"""
Cloud Dataflow (Apache Beam) Streaming Ingestion Pipeline.
Reads JSON events from Cloud Pub/Sub, validates schema, hashes PII (customer_email),
routes poison pills to a Dead-Letter Queue (DLQ) side-output, and writes valid rows
to BigQuery Bronze using Storage Write API.
"""

import argparse
import hashlib
import json
from datetime import datetime, timezone
from typing import Dict, Tuple


REQUIRED_FIELDS = {"event_id", "event_ts", "region", "customer_email", "amount_usd"}
VALID_REGIONS = {"US", "EMEA", "APAC"}


def hash_pii(value: str, salt: str = "gcp-lakehouse-salt") -> str:
    """Deterministic SHA-256 tokenization for PII before landing in BigQuery Bronze."""
    return hashlib.sha256(f"{salt}:{value.strip().lower()}".encode("utf-8")).hexdigest()


def validate_and_enrich_event(raw_bytes: bytes) -> Tuple[bool, Dict]:
    """
    Pure transform function (testable without Dataflow runtime).
    Returns (is_valid, payload_dict). Invalid payloads include 'dlq_reason' and 'raw'.
    """
    raw_text = raw_bytes.decode("utf-8", errors="replace").strip()
    try:
        evt = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return False, {"dlq_reason": f"MALFORMED_JSON: {exc}", "raw": raw_text}

    if not isinstance(evt, dict):
        return False, {"dlq_reason": "PAYLOAD_NOT_OBJECT", "raw": raw_text}

    missing = REQUIRED_FIELDS - set(evt.keys())
    if missing:
        return False, {"dlq_reason": f"MISSING_FIELDS: {sorted(missing)}", "raw": raw_text}

    if evt["region"] not in VALID_REGIONS:
        return False, {"dlq_reason": f"INVALID_REGION: {evt['region']}", "raw": raw_text}

    try:
        amount = float(evt["amount_usd"])
        if amount < 0:
            return False, {"dlq_reason": f"NEGATIVE_AMOUNT: {amount}", "raw": raw_text}
    except (TypeError, ValueError):
        return False, {"dlq_reason": f"NON_NUMERIC_AMOUNT: {evt.get('amount_usd')}", "raw": raw_text}

    enriched = {
        "event_id": str(evt["event_id"]),
        "event_ts": str(evt["event_ts"]),
        "region": str(evt["region"]),
        "customer_email_hash": hash_pii(str(evt["customer_email"])),
        "amount_usd": round(amount, 2),
        "ingestion_ts": datetime.now(timezone.utc).isoformat(),
    }
    return True, enriched


def run_dataflow_pipeline(input_subscription: str, bq_bronze_table: str, dlq_gcs_prefix: str, pipeline_args=None):
    import apache_beam as beam
    from apache_beam import pvalue
    from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

    VALID_TAG = "valid"
    DLQ_TAG = "dlq"

    class ParseAndValidateFn(beam.DoFn):
        def process(self, element: bytes):
            is_valid, payload = validate_and_enrich_event(element)
            if is_valid:
                yield pvalue.TaggedOutput(VALID_TAG, payload)
            else:
                yield pvalue.TaggedOutput(DLQ_TAG, json.dumps(payload))

    options = PipelineOptions(pipeline_args or [])
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        results = (
            p
            | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=input_subscription)
            | "ValidateAndHashPII" >> beam.ParDo(ParseAndValidateFn()).with_outputs(DLQ_TAG, main=VALID_TAG)
        )

        (
            results[VALID_TAG]
            | "WriteBQBronze" >> beam.io.WriteToBigQuery(
                table=bq_bronze_table,
                method=beam.io.WriteToBigQuery.Method.STORAGE_WRITE_API,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            )
        )

        (
            results[DLQ_TAG]
            | "WindowDLQ" >> beam.WindowInto(beam.window.FixedWindows(60))
            | "WriteDLQGCS" >> beam.io.WriteToText(dlq_gcs_prefix, file_name_suffix=".jsonl")
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run GCP Dataflow Streaming Lakehouse Pipeline")
    parser.add_argument("--subscription", required=True)
    parser.add_argument("--bq_table", required=True)
    parser.add_argument("--dlq_prefix", required=True)
    known_args, beam_args = parser.parse_known_args()
    run_dataflow_pipeline(known_args.subscription, known_args.bq_table, known_args.dlq_prefix, beam_args)
