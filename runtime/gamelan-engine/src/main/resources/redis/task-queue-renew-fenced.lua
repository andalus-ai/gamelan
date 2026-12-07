-- Atomically renew only the current PEL owner holding the exact fencing token.
-- KEYS[1] = task stream
-- KEYS[2] = fencing token hash
-- ARGV[1] = consumer group
-- ARGV[2] = stream entry ID
-- ARGV[3] = expected consumer
-- ARGV[4] = expected fencing token
-- ARGV[5] = maximum permitted PEL idle time in milliseconds
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if not pending or #pending == 0 then
    return 0
end

local entry = pending[1]
if entry[2] ~= ARGV[3] then
    return 0
end

local currentToken = redis.call('HGET', KEYS[2], ARGV[2])
if not currentToken or currentToken ~= ARGV[4] then
    return 0
end

local idle = tonumber(entry[3])
local maxIdle = tonumber(ARGV[5])
if not idle or not maxIdle or idle >= maxIdle then
    return 0
end

local claimed = redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[3], 0, ARGV[2])
if claimed and #claimed > 0 then
    return 1
end

return 0
