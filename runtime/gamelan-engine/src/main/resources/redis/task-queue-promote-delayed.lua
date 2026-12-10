-- Atomically promote a bounded batch of due delayed tasks to the ready stream.
-- KEYS[1] = ready stream; KEYS[2] = delayed sorted set; KEYS[3] = delayed payload hash
-- ARGV[1] = current epoch milliseconds; ARGV[2] = positive maximum batch size
-- Returns {promoted_count, missing_payload_count}.
local now = tonumber(ARGV[1])
local batchSize = tonumber(ARGV[2])
if not now or not batchSize or batchSize < 1 or batchSize ~= math.floor(batchSize) then
    return redis.error_reply('invalid promotion time or batch size')
end

local dueIds = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now, 'LIMIT', 0, batchSize)
local promoted = 0
local missing = 0
for _, recordId in ipairs(dueIds) do
    local payload = redis.call('HGET', KEYS[3], recordId)
    if payload then
        redis.call('XADD', KEYS[1], '*', 'payload', payload)
        promoted = promoted + 1
    else
        missing = missing + 1
    end
    redis.call('ZREM', KEYS[2], recordId)
    redis.call('HDEL', KEYS[3], recordId)
end
return {promoted, missing}
