-- Atomic read-only ownership verification for one v2 streamed task.
-- KEYS[1] task owner; KEYS[2] assignment envelope hash.
-- All keys must share the task partition hash tag.
-- ARGV[1] executor ID; ARGV[2] lease ID; ARGV[3] exact fencing token string.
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
return 1
