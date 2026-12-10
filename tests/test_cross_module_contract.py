"""Exercise the producer payloads against the Data API schemas."""

from data.ingestion.online_models import ForecastBatch, LinkBatch, SDNSnapshotV14
from ml.inference.online import build_forecast_batch
from testing.scripts.capture_contract_fixtures import (
    capture_sdn,
    capture_telemetry,
    forecast_model,
    predict_forecast,
)


def test_network_telemetry_uses_data_api_link_schema(tmp_path):
    batch = LinkBatch.model_validate(capture_telemetry(tmp_path))
    assert len({row.link_id for row in batch.samples}) == len(batch.samples) == 24


def test_sdn_snapshot_to_ml_forecast_matches_data_api(tmp_path):
    snapshot, _, apply = capture_sdn()
    SDNSnapshotV14.model_validate(snapshot)
    rows = predict_forecast(forecast_model(tmp_path), snapshot)
    payload = build_forecast_batch(
        snapshot["run_id"], snapshot["snapshot_id"], rows,
        method="persistence", snapshot=snapshot, horizon_H=5,
    )
    batch = ForecastBatch.model_validate(payload)
    assert len(batch.rows) == 240
    assert {row.forecast_start for row in batch.rows} == set(range(100, 105))
    assert len({row.flow_group_id for row in batch.rows}) == 48
    assert apply["response"]["status"] == "APPLIED"
