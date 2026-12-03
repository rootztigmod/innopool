SELECT batch_idx, slave, ready, num_attempts, start_time, end_time
FROM root_batch
WHERE benchmark_id = 'bf7a98a1ee048a00c4ec362fe70b8bbb'
ORDER BY batch_idx;
