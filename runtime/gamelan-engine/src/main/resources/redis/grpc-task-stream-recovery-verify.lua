-- Read-only validation for an entry returned by XAUTOCLAIM.
-- XAUTOCLAIM has already transferred PEL ownership to the recovery consumer.
-- This script intentionally does not XACK, XCLAIM, or mutate ownership metadata.
-- KEYS[1] task owner; KEYS[2] indexed stream message ID; KEYS[3] assignment envelope.
-- All keys share the task partition hash tag.
-- ARGV[1] executor ID; ARGV[2] lease ID; ARGV[3] exact fencing token string;
-- ARGV[4] task ID decoded from the stream payload; ARGV[5] claimed stream message ID.
local owner = redis.call('GET', KEYS[1])
if owner ~= ARGV[1] then
    return {0, 'owner mismatch'}
end
local assignment = redis.call('HMGET', KEYS[3], 'executorId', 'leaseId', 'fencingToken', 'messageId', 'taskId')
if not assignment[1] or not assignment[2] or not assignment[3] or not assignment[4] or not assignment[5] then
    return {0, 'assignment envelope is missing'}
end
if assignment[1] ~= ARGV[1] or assignment[2] ~= ARGV[2] or assignment[3] ~= ARGV[3] then
    return {0, 'assignment context mismatch'}
end
if assignment[5] ~= ARGV[4] then
    return {0, 'task id mismatch'}
end
local indexedMessageId = redis.call('GET', KEYS[2])
if not indexedMessageId or indexedMessageId ~= assignment[4] or assignment[4] ~= ARGV[5] then
    return {0, 'message id mismatch'}
end
return {1, 'verified'}
