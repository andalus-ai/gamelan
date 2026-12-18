-- Allocate a monotonically increasing fencing token only while this consumer owns the PEL entry.
-- KEYS[1] = task stream
-- KEYS[2] = fencing token hash (field = stream entry ID)
-- ARGV[1] = consumer group
-- ARGV[2] = stream entry ID
-- ARGV[3] = expected consumer
local pending = redis.call(
    'XPENDING',
    KEYS[1],
    ARGV[1],
    ARGV[2],
    ARGV[2],
    1
)

if not pending or #pending == 0 then
    return 0
end

local entry = pending[1]
if entry[2] ~= ARGV[3] then
    return 0
end

-- HINCRBY starts at 1 for a new entry and preserves the entry's ownership history
-- across XAUTOCLAIM/re-delivery. Do not clear this field during reclaim.
return redis.call('HINCRBY', KEYS[2], ARGV[2], 1)
