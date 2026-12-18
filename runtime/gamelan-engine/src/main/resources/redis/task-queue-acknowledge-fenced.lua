-- Atomically acknowledge a Redis Stream delivery only for its current owner and token.
-- KEYS[1] = task stream
-- KEYS[2] = fencing token hash (field = stream entry ID)
-- ARGV[1] = consumer group
-- ARGV[2] = stream entry ID
-- ARGV[3] = expected consumer
-- ARGV[4] = expected fencing token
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

-- Compare the decimal token strings exactly; Lua numbers cannot represent every
-- signed 64-bit Redis counter without precision loss.
local currentToken = redis.call('HGET', KEYS[2], ARGV[2])
if not currentToken or currentToken ~= ARGV[4] then
    return 0
end

local acknowledged = redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
if acknowledged ~= 1 then
    return 0
end

redis.call('HDEL', KEYS[2], ARGV[2])
return 1
