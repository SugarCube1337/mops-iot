CREATE TABLE samples (
    ts timestamptz NOT NULL,
    service text NOT NULL,
    metric text NOT NULL,
    rule text NOT NULL,
    value double precision NOT NULL,
    PRIMARY KEY (ts, service, metric, rule)
);
CREATE ROLE grafana LOGIN PASSWORD 'viewer-lab';
GRANT USAGE ON SCHEMA public TO grafana;
GRANT SELECT ON samples TO grafana;
