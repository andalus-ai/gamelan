-- Atomically verify current Redis consumer-group ownership and renew the PEL idle clock.
-- KEYS[1] = task stream
-- ARGV[1] = consumer group
-- ARGV[2] = stream entry ID
-- ARGV[3] = expected consumer
-- ARGV[4] = maximum permitted PEL idle time in milliseconds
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

local idle = tonumber(entry[3])
local maxIdle = tonumber(ARGV[4])
if not idle or not maxIdle or idle >= maxIdle then
    return 0
end

local claimed = redis.call(
    'XCLAIM',
    KEYS[1],
    ARGV[1],
    ARGV[3],
    0,
    ARGV[2]
)

if claimed and #claimed > 0 then
    return 1
end

return 0
