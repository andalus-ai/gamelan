-- Preserve legacy acknowledgements only for entries that have never been fenced.
-- KEYS[1] = task stream
-- KEYS[2] = fencing token hash (field = stream entry ID)
-- ARGV[1] = consumer group
-- ARGV[2] = stream entry ID
if redis.call('HEXISTS', KEYS[2], ARGV[2]) == 1 then
    return 0
end

return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
