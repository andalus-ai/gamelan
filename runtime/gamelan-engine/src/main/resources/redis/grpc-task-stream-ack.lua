-- Atomically acknowledge one v2 streamed task after validating its owner envelope.
-- KEYS[1] task owner; KEYS[2] assignment envelope hash; KEYS[3] executor in-flight sorted set.
-- All keys must share the task partition hash tag.
-- ARGV[1] executor ID; ARGV[2] lease ID; ARGV[3] exact fencing token string;
-- ARGV[4] acknowledgement timestamp in epoch milliseconds; ARGV[5] task ID.
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return redis.error_reply('stream task owner mismatch')
end

local assignment = redis.call('HMGET', KEYS[2], 'executorId', 'leaseId', 'fencingToken')
if not assignment[1] or not assignment[2] or not assignment[3] then
    return redis.error_reply('stream task assignment envelope is missing')
end
if assignment[1] ~= ARGV[1]
        or assignment[2] ~= ARGV[2]
        or assignment[3] ~= ARGV[3] then
    return redis.error_reply('stream task assignment context mismatch')
end

if not string.match(ARGV[4], '^%d+$') then
    return redis.error_reply('acknowledgement timestamp must be a non-negative integer')
end
if not ARGV[5] or ARGV[5] == '' then
    return redis.error_reply('task id is required')
end

redis.call('ZADD', KEYS[3], ARGV[4], ARGV[5])
return 1
