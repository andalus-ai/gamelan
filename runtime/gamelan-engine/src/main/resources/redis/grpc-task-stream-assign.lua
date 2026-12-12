-- Atomic, idempotent assignment for one task's v2 partition.
-- KEYS[1] executor inbox stream; KEYS[2] task owner; KEYS[3] task message id.
-- KEYS[4] task assignment metadata hash. All keys share the partition hash tag.
-- ARGV[1] serialized task payload; ARGV[2] executor id; ARGV[3] lease id.
-- ARGV[4] fencing token as a decimal string (never convert it to a Lua number).
if redis.call('EXISTS', KEYS[2]) == 1 then
    return {0, ''}
end

local messageId = redis.call('XADD', KEYS[1], '*', 'payload', ARGV[1])
redis.call('SET', KEYS[2], ARGV[2])
redis.call('SET', KEYS[3], messageId)
redis.call('HSET', KEYS[4],
    'executorId', ARGV[2],
    'leaseId', ARGV[3],
    'fencingToken', ARGV[4],
    'messageId', messageId)
return {1, messageId}
