-- Atomic, idempotent assignment for one task's v2 partition.
-- KEYS[1] executor inbox stream; KEYS[2] task owner; KEYS[3] task message id.
-- KEYS[4] assignment envelope hash. All keys share the partition hash tag.
-- ARGV[1] serialized payload; ARGV[2] executor ID; ARGV[3] lease ID;
-- ARGV[4] fencing token as an exact decimal string (never converted to a Lua number).
local executorId = ARGV[2]
local leaseId = ARGV[3]
local fencingToken = ARGV[4]
if not executorId or executorId == '' then
    return redis.error_reply('executor id is required')
end
if not leaseId then
    return redis.error_reply('lease id argument is required')
end
if not fencingToken or not string.match(fencingToken, '^%d+$') then
    return redis.error_reply('fencing token must be a non-negative decimal string')
end
if fencingToken ~= '0' and leaseId == '' then
    return redis.error_reply('fenced assignment requires a lease id')
end
if redis.call('EXISTS', KEYS[2]) == 1 then
    return {0, ''}
end

local messageId = redis.call('XADD', KEYS[1], '*', 'payload', ARGV[1])
redis.call('SET', KEYS[2], executorId)
redis.call('SET', KEYS[3], messageId)
redis.call('HSET', KEYS[4],
    'executorId', executorId,
    'leaseId', leaseId,
    'fencingToken', fencingToken,
    'messageId', messageId)
return {1, messageId}
