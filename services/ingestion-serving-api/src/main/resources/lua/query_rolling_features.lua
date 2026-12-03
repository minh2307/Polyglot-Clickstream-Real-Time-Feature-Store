local now = tonumber(ARGV[1])
local prune = ARGV[2] == '1'
local counts = {}
for i, key in ipairs(KEYS) do
    local first = now - tonumber(ARGV[i + 2])
    if prune then
        redis.call('ZREMRANGEBYSCORE', key, '-inf', first - 1)
    end
    counts[i] = redis.call('ZCOUNT', key, first, now)
end
return counts
