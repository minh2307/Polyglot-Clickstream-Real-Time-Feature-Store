local ready = redis.call('GET', KEYS[1])
if not ready then return {} end
local finalized, floor = string.match(ready, '^(%d+):(%d+)$')
if not finalized then return {} end
finalized, floor = tonumber(finalized), tonumber(floor)
local cutoff = tonumber(ARGV[1]) or finalized
local fractional = tonumber(ARGV[2])
if cutoff < floor or cutoff + fractional > finalized then return {} end

local limit = tonumber(ARGV[3])
local cacheable = cutoff == finalized and fractional == 0 and limit <= 50
local cached = cacheable and redis.call('GET', KEYS[3])
local items
if cached then
    local snapshot = cjson.decode(cached)
    if snapshot[1] == cutoff then items = snapshot[2] end
end
if not items then
    local scores = {}
    local lower = cutoff - 3600000 + fractional
    for _, member in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], lower, cutoff)) do
        local event = cjson.decode(member)
        for _, product in ipairs(event[2]) do
            scores[product] = (scores[product] or 0) + event[3]
        end
    end
    items = {}
    for product, score in pairs(scores) do
        items[#items + 1] = {product, score}
    end
    table.sort(items, function(a, b)
        if a[2] == b[2] then return a[1] < b[1] end
        return a[2] > b[2]
    end)
    if cacheable then
        for i = #items, 51, -1 do items[i] = nil end
        -- The read remains available even if Redis cannot allocate a cache entry.
        redis.pcall('SET', KEYS[3], cjson.encode({cutoff, items}), 'EX', 15)
    end
end
local result = {cutoff}
for i = 1, math.min(#items, limit) do
    result[#result + 1] = items[i][1]
    result[#result + 1] = tostring(items[i][2])
end
return result
