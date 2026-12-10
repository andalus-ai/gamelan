-- Atomically promote a bounded batch of due delayed tasks to the ready stream.
-- KEYS[1] = ready stream; KEYS[2] = delayed sorted set; KEYS[3] = delayed payload hash
-- ARGV[1] = current epoch milliseconds; ARGV[2] = positive maximum batch size
-- Returns {promoted_count, missing_payload_count}.
local function keyType(key)
    local result = redis.call('TYPE', key)
    if type(result) == 'table' then return result.ok end
    return result
end
local function validInteger(value, minimum)
    local number = tonumber(value)
    return number and number == number and number < math.huge
        and number >= minimum and number == math.floor(number)
end

-- Preflight all key types before any promotion writes. Redis does not roll back
-- prior script writes if a later command fails with WRONGTYPE.
local streamType = keyType(KEYS[1])
local indexType = keyType(KEYS[2])
local payloadType = keyType(KEYS[3])
if streamType ~= 'none' and streamType ~= 'stream' then
    return redis.error_reply('ready queue key must be a stream')
end
if indexType ~= 'none' and indexType ~= 'zset' then
    return redis.error_reply('delayed index key must be a sorted set')
end
if payloadType ~= 'none' and payloadType ~= 'hash' then
    return redis.error_reply('delayed payload key must be a hash')
end
if not validInteger(ARGV[1], 0) or not validInteger(ARGV[2], 1) then
    return redis.error_reply('invalid promotion time or batch size')
end
local now = tonumber(ARGV[1])
local batchSize = tonumber(ARGV[2])
if batchSize > 10000 then
    return redis.error_reply('promotion batch size exceeds maximum of 10000')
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
