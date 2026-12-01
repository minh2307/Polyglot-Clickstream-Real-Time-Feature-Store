-- Atomically claim due pending cart sessions and transition ACTIVE/CHECKOUT_IN_PROGRESS -> ABANDON_EMIT_PENDING
-- KEYS[1] = {prefix}cart:abandon:pending
-- ARGV[1] = now_ms
-- ARGV[2] = lease_ms
-- ARGV[3] = batch_limit
-- ARGV[4] = key_prefix

local now_ms = tonumber(ARGV[1])
local lease_ms = tonumber(ARGV[2])
local batch_limit = tonumber(ARGV[3])
local p = ARGV[4] or ""

local candidates = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", now_ms, "LIMIT", 0, batch_limit)
local claimed = {}

for _, session_id in ipairs(candidates) do
    local cart_key = p .. "cart:active:" .. session_id
    if redis.call("EXISTS", cart_key) == 0 then
        redis.call("ZREM", KEYS[1], session_id)
    else
        local status = redis.call("HGET", cart_key, "status") or "EMPTY"
        local item_count = tonumber(redis.call("HGET", cart_key, "item_count")) or 0
        local lease_until = tonumber(redis.call("HGET", cart_key, "lease_until_ms")) or 0

        if item_count <= 0 or status == "COMPLETED" or status == "ABANDONED" or status == "EMPTY" then
            redis.call("ZREM", KEYS[1], session_id)
        elseif status == "ACTIVE" or status == "CHECKOUT_IN_PROGRESS" or (status == "ABANDON_EMIT_PENDING" and now_ms >= lease_until) then
            local new_lease = now_ms + lease_ms
            redis.call("HSET", cart_key, "status", "ABANDON_EMIT_PENDING", "lease_until_ms", tostring(new_lease))
            redis.call("ZADD", KEYS[1], new_lease, session_id)
            redis.call("EXPIRE", cart_key, 86400)

            local snap = {
                session_id = session_id,
                user_id = redis.call("HGET", cart_key, "user_id") or "",
                cart_cycle = tonumber(redis.call("HGET", cart_key, "cart_cycle")) or 1,
                items_json = redis.call("HGET", cart_key, "items_json") or "{}",
                item_count = item_count,
                cart_value_minor = tonumber(redis.call("HGET", cart_key, "cart_value_minor")) or 0,
                last_activity_ts_ms = tonumber(redis.call("HGET", cart_key, "last_activity_ts_ms")) or now_ms
            }
            table.insert(claimed, cjson.encode(snap))
        end
    end
end

return claimed
