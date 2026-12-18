-- Atomically validate ownership, acknowledge the Redis stream entry, and clean indexes.
-- KEYS[1] executor inbox stream; KEYS[2] task owner; KEYS[3] task message ID;
-- KEYS[4] assignment envelope hash; KEYS[5] executor in-flight sorted set.
-- All keys must share the task partition hash tag.
-- ARGV[1] consumer group; ARGV[2] executor ID; ARGV[3] lease ID;
-- ARGV[4] exact fencing token string; ARGV[5] task ID.
if redis.call('GET', KEYS[2]) ~= ARGV[2] then
    return redis.error_reply('stream task owner mismatch')
end

local assignment = redis.call('HMGET', KEYS[4],
    'executorId', 'leaseId', 'fencingToken', 'messageId', 'taskId')
if not assignment[1] or not assignment[2] or not assignment[3]
        or not assignment[4] or not assignment[5] then
    return redis.error_reply('stream task assignment envelope is missing')
end
if assignment[1] ~= ARGV[2]
        or assignment[2] ~= ARGV[3]
        or assignment[3] ~= ARGV[4]
        or assignment[5] ~= ARGV[5] then
    return redis.error_reply('stream task assignment context mismatch')
end

local indexedMessageId = redis.call('GET', KEYS[3])
if not indexedMessageId or indexedMessageId ~= assignment[4] then
    return redis.error_reply('stream task message index mismatch')
end

-- XACK is deliberately performed before deleting ownership metadata. If the
-- group is missing or the stream operation errors, no cleanup commands run.
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], assignment[4])
redis.call('ZREM', KEYS[5], ARGV[5])
redis.call('DEL', KEYS[2], KEYS[3], KEYS[4])
return {1, acknowledged}
