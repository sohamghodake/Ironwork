-- +goose Up

-- Output of the worker's job handler, persisted with the terminal status so
-- GET /jobs/{id} shows what a job computed, not just that it finished. jsonb
-- because results are small structured documents (a nonce and hash, a prime
-- count, word frequencies, a fetch digest). NULL for failed jobs and for jobs
-- that finished before this column existed. ALTER on the partitioned parent
-- propagates to every partition.
ALTER TABLE jobs ADD COLUMN result jsonb;

-- +goose Down
ALTER TABLE jobs DROP COLUMN result;
