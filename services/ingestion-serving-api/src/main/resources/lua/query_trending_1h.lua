-- Aggregate 13 five-minute trending buckets into short-lived cache key and return top-K
-- KEYS[1] = cache_key (trending:products:1h:cache)
-- KEYS[2..14] = 13 bucket keys
-- ARGV[1] = cache_ttl_sec
-- ARGV[2] = limit (top K)

local cache_key = KEYS[1]
local ttl = tonumber(ARGV[1]) or 10
local limit = tonumber(ARGV[2]) or 10

if redis.call("EXISTS", cache_key) == 0 then
    local bucket_keys = {}
    for i = 2, #KEYS do
        table.insert(bucket_keys, KEYS[i])
    end
    redis.call("ZUNIONSTORE", cache_key, #bucket_keys, unpack(bucket_keys))
    redis.call("EXPIRE", cache_key, ttl)
end

return redis.call("ZREVRANGE", cache_key, 0, limit - 1, "WITHSCORES")
