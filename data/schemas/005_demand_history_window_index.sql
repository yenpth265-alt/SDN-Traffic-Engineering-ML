BEGIN;

-- TC-I01: readiness, SDN demand-history and Snapshot ingest all filter one run by
-- window_start_utc. The primary key (run_id, flow_group_id, bin_index) cannot serve
-- that range, so each call scanned every demand row of the run (grows with run age).
CREATE INDEX IF NOT EXISTS demand_observations_run_window
    ON public.demand_observations (run_id, window_start_utc);

INSERT INTO public.schema_migrations (version) VALUES (5);

COMMIT;
