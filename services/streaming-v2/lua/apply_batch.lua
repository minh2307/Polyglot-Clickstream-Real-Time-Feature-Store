local state, offsets, seen, events, side, partitions = unpack(KEYS)
local records = cjson.decode(ARGV[1])
local now = tonumber(ARGV[2])
local started = tonumber(ARGV[3])
local eof = cjson.decode(ARGV[4])
local count = tonumber(ARGV[5])
local fixtures = ARGV[6] == '1'
local watermark = tonumber(redis.call('HGET', state, 'watermark'))
local progress = redis.call('HMGET', partitions, unpack(cjson.decode(ARGV[7])))
for i = 1, count do
    progress[i] = progress[i] and cjson.decode(progress[i]) or {}
end

local function finalize()
    local candidate, floor
    for i = 1, count do
        local p = progress[i]
        local idle = eof[tostring(i - 1)] and now - (p.last or started) >= 60000
        if p.floor == nil then return end
        floor = math.max(floor or p.floor, p.floor)
        if fixtures or not idle then
            local cutoff = fixtures and p.barrier or (not fixtures and p.max and p.max - 300000)
            if not cutoff then return end
            candidate = math.min(candidate or cutoff, cutoff)
        end
    end
    if candidate and candidate >= floor and (not watermark or candidate > watermark) then
        watermark = candidate
        redis.call('HSET', state, 'watermark', watermark, 'floor', floor)
    end
end

local function reject(row, reason)
    redis.call('HINCRBY', state, reason, 1)
    redis.call('XADD', side, '*', 'reason', reason, 'event_id', row.id or '',
        'partition', row.partition, 'offset', row.offset, 'record', row.raw)
end

for _, row in ipairs(records) do
    local id = tostring(row.partition)
    if row.offset > (tonumber(redis.call('HGET', offsets, id)) or -1) then
        local p = progress[row.partition + 1]
        p.last = now
        if row.floor then
            p.floor = row.floor
        elseif row.barrier then
            p.barrier = math.max(p.barrier or row.barrier, row.barrier)
        elseif row.reason then
            reject(row, row.reason)
        elseif redis.call('SADD', seen, row.id) == 1 then
            if row.ts < 0 or row.ingested < 0 or row.ts > row.ingested + 300000
                or row.ingested > row.observed + 300000 then
                reject(row, 'out_of_bounds')
            else
                p.max = math.max(p.max or row.ts, row.ts)
                if watermark and row.ts <= watermark then
                    reject(row, 'post_watermark')
                elseif row.weight > 0 then
                    redis.call('ZADD', events, row.ts, cjson.encode({row.id, row.products, row.weight}))
                end
            end
        end
        redis.call('HSET', partitions, id, cjson.encode(p))
        redis.call('HSET', offsets, id, row.offset)
        finalize()
    end
end
finalize()
-- Always write on this connection, including a retried Kafka offset, before WAITAOF.
redis.call('HINCRBY', state, 'applied_batches', 1)
if watermark then
    return {watermark, tonumber(redis.call('HGET', state, 'floor'))}
end
return {}
