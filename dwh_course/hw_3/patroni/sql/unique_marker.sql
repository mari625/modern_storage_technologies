CREATE TABLE IF NOT EXISTS patroni_test (
    id serial PRIMARY KEY,
    marker text NOT NULL,
    created_at timestamptz DEFAULT now()
);
INSERT INTO patroni_test (marker) VALUES ('patroni-marker-001');