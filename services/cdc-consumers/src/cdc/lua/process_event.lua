-- Phase 3 Atomic Event Processor for Hot Path (3-Phase Structure)
-- KEYS[1] = processed:hot:{event_id} (or prefixed)
-- ARGV[1] = JSON string of normalized event payload

if redis.call("EXISTS", KEYS[1]) == 1 then
    return 0
end

local ok, ev = pcall(cjson.decode, ARGV[1])
if not ok or type(ev) ~= "table" then
    return redis.error_reply("INVALID_LUA_INPUT: malformed JSON payload")
end

local p = ev.key_prefix or ""
local event_id = ev.event_id
local event_type = ev.event_type
local user_id = ev.user_id
local session_id = ev.session_id
local event_ts_ms = tonumber(ev.event_ts_ms)
local now_ms = tonumber(ev.now_ms)
local abandon_timeout_ms = tonumber(ev.abandon_timeout_ms)
local checkout_timeout_ms = tonumber(ev.checkout_timeout_ms)
local replay_horizon_sec = tonumber(ev.replay_horizon_sec) or 259200

if type(event_id) ~= "string" or event_id == "" or
   type(event_type) ~= "string" or event_type == "" or
   type(user_id) ~= "string" or user_id == "" or
   type(session_id) ~= "string" or session_id == "" or
   not event_ts_ms or not now_ms or not abandon_timeout_ms or not checkout_timeout_ms or
   abandon_timeout_ms <= 0 or checkout_timeout_ms <= 0 or replay_horizon_sec <= 0 then
    return redis.error_reply("INVALID_LUA_INPUT: missing or invalid core event attributes")
end

if event_type == "product_view" then
    if type(ev.product_id) ~= "string" or ev.product_id == "" then
        return redis.error_reply("INVALID_LUA_INPUT: product_view requires product_id")
    end
elseif event_type == "add_to_cart" then
    local qty = tonumber(ev.quantity)
    local up = tonumber(ev.unit_price_minor)
    if type(ev.product_id) ~= "string" or ev.product_id == "" or not qty or qty < 1 or not up or up < 0 then
        return redis.error_reply("INVALID_LUA_INPUT: invalid add_to_cart fields")
    end
elseif event_type == "remove_from_cart" then
    local qty = tonumber(ev.quantity)
    if type(ev.product_id) ~= "string" or ev.product_id == "" or not qty or qty < 1 then
        return redis.error_reply("INVALID_LUA_INPUT: invalid remove_from_cart fields")
    end
elseif event_type == "checkout_started" or event_type == "checkout_completed" then
    if type(ev.items) ~= "table" then
        return redis.error_reply("INVALID_LUA_INPUT: checkout event requires items array")
    end
end

-- Phase 2: All inputs validated; perform deterministic state updates

local function add_window_zset(key, member, score_ms, cutoff_ms, ttl_sec)
    redis.call("ZADD", key, score_ms, member)
    redis.call("ZREMRANGEBYSCORE", key, "-inf", "(" .. tostring(cutoff_ms))
    redis.call("EXPIRE", key, ttl_sec)
end

local function is_newer_event(ts_new, prio_new, id_new, ts_old, prio_old, id_old)
    if ts_new > ts_old then return true end
    if ts_new < ts_old then return false end
    if prio_new > prio_old then return true end
    if prio_new < prio_old then return false end
    return id_new >= id_old
end

local prio_map = {
    product_view = 1,
    search_query = 1,
    filter_applied = 1,
    add_to_cart = 2,
    remove_from_cart = 3,
    checkout_started = 4,
    checkout_completed = 5,
    cart_abandon = 6
}
local step_prio = prio_map[event_type] or 1

local lateness_ms = now_ms - event_ts_ms
local within_1h = (lateness_ms <= 3600000)
local within_24h = (lateness_ms <= 86400000)
local effective_sec = math.floor(math.min(event_ts_ms, now_ms) / 1000)
local bucket_epoch = math.floor(effective_sec / 300) * 300
local bucket_key = p .. "trending:products:5m:" .. tostring(bucket_epoch)

-- 2A. Per-entity sliding window features, trending buckets, recent views
if event_type == "product_view" then
    if within_1h then
        add_window_zset(p .. "feature:user:" .. user_id .. ":views", event_id, event_ts_ms, now_ms - 3600000, 7200)
        add_window_zset(p .. "feature:product:" .. ev.product_id .. ":views", event_id, event_ts_ms, now_ms - 3600000, 7200)
        redis.call("ZINCRBY", bucket_key, 1.0, ev.product_id)
        redis.call("EXPIRE", bucket_key, 4800)
    end
    if within_24h then
        local rv_key = p .. "user:" .. user_id .. ":recent_views"
        redis.call("LREM", rv_key, 0, ev.product_id)
        redis.call("LPUSH", rv_key, ev.product_id)
        redis.call("LTRIM", rv_key, 0, 9)
        redis.call("EXPIRE", rv_key, 604800)
    end
    local svp_key = p .. "session:" .. session_id .. ":viewed_products"
    redis.call("SADD", svp_key, ev.product_id)
    redis.call("EXPIRE", svp_key, 1800)
elseif event_type == "search_query" then
    if within_1h then
        add_window_zset(p .. "feature:user:" .. user_id .. ":searches", event_id, event_ts_ms, now_ms - 3600000, 7200)
    end
elseif event_type == "add_to_cart" then
    if within_24h then
        add_window_zset(p .. "feature:user:" .. user_id .. ":cart_adds", event_id, event_ts_ms, now_ms - 86400000, 93600)
    end
    if within_1h then
        add_window_zset(p .. "feature:product:" .. ev.product_id .. ":cart_adds", event_id, event_ts_ms, now_ms - 3600000, 7200)
        redis.call("ZINCRBY", bucket_key, 3.0, ev.product_id)
        redis.call("EXPIRE", bucket_key, 4800)
    end
elseif event_type == "checkout_started" or event_type == "checkout_completed" then
    if within_1h then
        local weight = (event_type == "checkout_started") and 4.0 or 5.0
        local seen = {}
        for _, item in ipairs(ev.items) do
            if type(item) == "table" and type(item.product_id) == "string" and item.product_id ~= "" then
                if not seen[item.product_id] then
                    seen[item.product_id] = true
                    redis.call("ZINCRBY", bucket_key, weight, item.product_id)
                end
            end
        end
        redis.call("EXPIRE", bucket_key, 4800)
    end
end

-- 2B. Session hash updates
local sess_key = p .. "session:" .. session_id
local existing_first = tonumber(redis.call("HGET", sess_key, "first_event_ts_ms"))
local existing_last = tonumber(redis.call("HGET", sess_key, "last_event_ts_ms"))
redis.call("HSET", sess_key, "user_id", user_id)
if type(ev.device_type) == "string" and ev.device_type ~= "" then
    redis.call("HSET", sess_key, "device_type", ev.device_type)
end
if type(ev.utm_source) == "string" and ev.utm_source ~= "" then
    redis.call("HSET", sess_key, "utm_source", ev.utm_source)
end
if not existing_first or event_ts_ms < existing_first then
    redis.call("HSET", sess_key, "first_event_ts_ms", tostring(event_ts_ms))
end
if not existing_last or event_ts_ms >= existing_last then
    redis.call("HSET", sess_key, "last_event_ts_ms", tostring(event_ts_ms))
    redis.call("HSET", sess_key, "last_event_type", event_type)
end
redis.call("HINCRBY", sess_key, "event_count", 1)
redis.call("EXPIRE", sess_key, 1800)

-- 2C. Cart State Machine (add_to_cart, remove_from_cart, checkout_started, checkout_completed, cart_abandon)
if event_type == "add_to_cart" or event_type == "remove_from_cart" or
   event_type == "checkout_started" or event_type == "checkout_completed" or event_type == "cart_abandon" then
    local cart_key = p .. "cart:active:" .. session_id
    local pending_key = p .. "cart:abandon:pending"
    local cur_status = redis.call("HGET", cart_key, "status") or "EMPTY"
    local cur_cycle = tonumber(redis.call("HGET", cart_key, "cart_cycle")) or 1
    local cur_last_ts = tonumber(redis.call("HGET", cart_key, "last_event_ts_ms")) or -1
    local cur_last_prio = tonumber(redis.call("HGET", cart_key, "last_event_priority")) or 0
    local cur_last_id = redis.call("HGET", cart_key, "last_event_id") or ""

    if is_newer_event(event_ts_ms, step_prio, event_id, cur_last_ts, cur_last_prio, cur_last_id) then
        local raw_items = redis.call("HGET", cart_key, "items_json")
        local items = {}
        if raw_items and raw_items ~= "" then
            local dec_ok, decoded = pcall(cjson.decode, raw_items)
            if dec_ok and type(decoded) == "table" then
                items = decoded
            end
        end

        if event_type == "add_to_cart" then
            if cur_status == "COMPLETED" or cur_status == "ABANDONED" then
                cur_cycle = cur_cycle + 1
                items = {}
            end
            local pid = ev.product_id
            local qty = tonumber(ev.quantity)
            local up = tonumber(ev.unit_price_minor)
            local entry = items[pid] or { qty = 0, unit_price_minor = up }
            entry.qty = (tonumber(entry.qty) or 0) + qty
            entry.unit_price_minor = up
            items[pid] = entry

            local total_count = 0
            local total_minor = 0
            for _, v in pairs(items) do
                local q = tonumber(v.qty) or 0
                local u = tonumber(v.unit_price_minor) or 0
                total_count = total_count + q
                total_minor = total_minor + (q * u)
            end

            redis.call("HSET", cart_key,
                "user_id", user_id,
                "status", "ACTIVE",
                "cart_cycle", tostring(cur_cycle),
                "items_json", cjson.encode(items),
                "item_count", tostring(total_count),
                "cart_value_minor", tostring(total_minor),
                "last_activity_ts_ms", tostring(event_ts_ms),
                "last_event_ts_ms", tostring(event_ts_ms),
                "last_event_priority", tostring(step_prio),
                "last_event_id", event_id
            )
            redis.call("ZADD", pending_key, event_ts_ms + abandon_timeout_ms, session_id)
        elseif event_type == "remove_from_cart" then
            local pid = ev.product_id
            local qty = tonumber(ev.quantity)
            if items[pid] then
                local new_qty = (tonumber(items[pid].qty) or 0) - qty
                if new_qty <= 0 then
                    items[pid] = nil
                else
                    items[pid].qty = new_qty
                end
            end

            local total_count = 0
            local total_minor = 0
            for _, v in pairs(items) do
                local q = tonumber(v.qty) or 0
                local u = tonumber(v.unit_price_minor) or 0
                total_count = total_count + q
                total_minor = total_minor + (q * u)
            end

            local next_status = (total_count > 0) and "ACTIVE" or "EMPTY"
            local encoded_items = (total_count > 0) and cjson.encode(items) or "{}"
            redis.call("HSET", cart_key,
                "user_id", user_id,
                "status", next_status,
                "cart_cycle", tostring(cur_cycle),
                "items_json", encoded_items,
                "item_count", tostring(total_count),
                "cart_value_minor", tostring(total_minor),
                "last_activity_ts_ms", tostring(event_ts_ms),
                "last_event_ts_ms", tostring(event_ts_ms),
                "last_event_priority", tostring(step_prio),
                "last_event_id", event_id
            )
            if total_count > 0 then
                redis.call("ZADD", pending_key, event_ts_ms + abandon_timeout_ms, session_id)
            else
                redis.call("ZREM", pending_key, session_id)
            end
        elseif event_type == "checkout_started" then
            if cur_status == "ACTIVE" or cur_status == "CHECKOUT_IN_PROGRESS" then
                redis.call("HSET", cart_key,
                    "user_id", user_id,
                    "status", "CHECKOUT_IN_PROGRESS",
                    "last_activity_ts_ms", tostring(event_ts_ms),
                    "last_event_ts_ms", tostring(event_ts_ms),
                    "last_event_priority", tostring(step_prio),
                    "last_event_id", event_id
                )
                redis.call("ZADD", pending_key, event_ts_ms + checkout_timeout_ms, session_id)
            end
        elseif event_type == "checkout_completed" then
            redis.call("HSET", cart_key,
                "user_id", user_id,
                "status", "COMPLETED",
                "cart_cycle", tostring(cur_cycle),
                "last_activity_ts_ms", tostring(event_ts_ms),
                "last_event_ts_ms", tostring(event_ts_ms),
                "last_event_priority", tostring(step_prio),
                "last_event_id", event_id
            )
            redis.call("ZREM", pending_key, session_id)
        elseif event_type == "cart_abandon" then
            local ev_cycle = tonumber(ev.cart_cycle) or cur_cycle
            if cur_status ~= "COMPLETED" and ev_cycle == cur_cycle then
                redis.call("HSET", cart_key,
                    "status", "ABANDONED",
                    "last_event_ts_ms", tostring(event_ts_ms),
                    "last_event_priority", tostring(step_prio),
                    "last_event_id", event_id
                )
                redis.call("ZREM", pending_key, session_id)
            end
        end
        redis.call("EXPIRE", cart_key, 86400)
    end
end

-- Phase 3: Commit idempotency marker strictly LAST after all mutations succeeded
local trace = ev.trace_id
if type(trace) == "string" and #trace == 32 and string.match(trace, "^%x+$") then
    local clock = redis.call("TIME")
    local committed_ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
    redis.call("SET", KEYS[1], trace .. ":" .. string.format("%.0f", committed_ms), "EX", replay_horizon_sec)
    if ev.observe_live == true and tonumber(ev.ingested_ms) then
        redis.pcall("SET", p .. "metrics:cdc:hot_lag_ms",
            math.max(0, committed_ms - tonumber(ev.ingested_ms)), "EX", 60)
    end
else
    redis.call("SET", KEYS[1], "1", "EX", replay_horizon_sec)
end
return within_1h and 1 or 2
