-- Atomically move a current fenced delivery into the durable delayed store.
-- KEYS[1] = ready stream; KEYS[2] = fencing hash
-- KEYS[3] = delayed sorted set; KEYS[4] = delayed payload hash
-- ARGV[1] = consumer group; ARGV[2] = original stream entry ID
-- ARGV[3] = expected consumer; ARGV[4] = expected fencing token (decimal string)
-- ARGV[5] = maximum permitted PEL idle time in milliseconds
-- ARGV[6] = due-at epoch milliseconds; ARGV[7] = unique delayed record ID
-- ARGV[8] = exact serialized task payload
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if not pending or #pending == 0 then return 0 end
local entry = pending[1]
if entry[2] ~= ARGV[3] then return 0 end

-- Never convert a fencing token to a Lua number; exact string comparison is required.
local currentToken = redis.call('HGET', KEYS[2], ARGV[2])
if not currentToken or currentToken ~= ARGV[4] then return 0 end

local idle = tonumber(entry[3])
local maxIdle = tonumber(ARGV[5])
local dueAt = tonumber(ARGV[6])
if not idle or not maxIdle or idle >= maxIdle or not dueAt then return 0 end
if ARGV[7] == '' or ARGV[8] == '' then return redis.error_reply('delayed record ID and payload must be non-empty') end
if redis.call('ZSCORE', KEYS[3], ARGV[7]) or redis.call('HEXISTS', KEYS[4], ARGV[7]) == 1 then
    return redis.error_reply('delayed record ID collision')
end

redis.call('HSET', KEYS[4], ARGV[7], ARGV[8])
redis.call('ZADD', KEYS[3], dueAt, ARGV[7])
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acknowledged ~= 1 then
    redis.call('ZREM', KEYS[3], ARGV[7])
    redis.call('HDEL', KEYS[4], ARGV[7])
    return 0
end
redis.call('HDEL', KEYS[2], ARGV[2])
return 1
