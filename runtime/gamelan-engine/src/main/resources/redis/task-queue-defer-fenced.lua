-- Atomically append a deferred replacement and acknowledge the current fenced delivery.
-- KEYS[1] = task stream
-- KEYS[2] = fencing token hash (field = original stream entry ID)
-- ARGV[1] = consumer group
-- ARGV[2] = original stream entry ID
-- ARGV[3] = expected consumer
-- ARGV[4] = expected fencing token (exact decimal string)
-- ARGV[5] = maximum permitted PEL idle time in milliseconds
-- ARGV[6] = serialized replacement task payload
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

-- Compare token strings exactly; Lua numbers lose precision for large 64-bit tokens.
local currentToken = redis.call('HGET', KEYS[2], ARGV[2])
if not currentToken or currentToken ~= ARGV[4] then
    return 0
end

local idle = tonumber(entry[3])
local maxIdle = tonumber(ARGV[5])
if not idle or not maxIdle or idle >= maxIdle then
    return 0
end

-- Keep replacement creation and original acknowledgement in the same script.
local replacementId = redis.call('XADD', KEYS[1], '*', 'payload', ARGV[6])
local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acknowledged ~= 1 then
    redis.call('XDEL', KEYS[1], replacementId)
    return 0
end

redis.call('HDEL', KEYS[2], ARGV[2])
return 1
