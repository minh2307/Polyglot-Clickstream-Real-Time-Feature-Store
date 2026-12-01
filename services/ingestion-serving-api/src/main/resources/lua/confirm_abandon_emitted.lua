-- Confirm cart_abandon persisted in MongoDB; transition ABANDON_EMIT_PENDING -> ABANDONED and clear pending queue
-- KEYS[1] = {prefix}cart:abandon:pending
-- KEYS[2] = {prefix}cart:active:{session_id}
-- ARGV[1] = session_id
-- ARGV[2] = expected_cart_cycle

local status = redis.call("HGET", KEYS[2], "status")
local cur_cycle = tonumber(redis.call("HGET", KEYS[2], "cart_cycle")) or 0
local expected_cycle = tonumber(ARGV[2])

if status == "ABANDON_EMIT_PENDING" and cur_cycle == expected_cycle then
    redis.call("HSET", KEYS[2], "status", "ABANDONED", "lease_until_ms", "0")
    redis.call("ZREM", KEYS[1], ARGV[1])
    return 1
elseif status == "COMPLETED" then
    redis.call("ZREM", KEYS[1], ARGV[1])
    return 0
end
return 0
