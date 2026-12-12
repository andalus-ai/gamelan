-- Atomic, idempotent assignment for one task's v2 partition.
-- KEYS[1] executor inbox stream; KEYS[2] task owner; KEYS[3] task message id.
-- All keys must share the partition hash tag.
-- ARGV[1] serialized task payload; ARGV[2] executor id.
if redis.call('EXISTS', KEYS[2]) == 1 then
    return {0, ''}
end

local messageId = redis.call('XADD', KEYS[1], '*', 'payload', ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
redis.call('SET', KEYS[3], messageId)
return {1, messageId}
