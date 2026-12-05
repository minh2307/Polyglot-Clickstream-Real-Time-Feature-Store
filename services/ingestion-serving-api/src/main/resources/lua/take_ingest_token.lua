local capacity, refill = tonumber(ARGV[1]), tonumber(ARGV[2])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000000 + tonumber(clock[2])
local state = redis.call('HMGET', KEYS[1], 'tokens', 'time')
local last = tonumber(state[2]) or now
local elapsed = math.max(0, now - last)
local tokens = math.min(capacity, (tonumber(state[1]) or capacity) + elapsed * refill / 1000000)
local retry = 0
if tokens >= 1 then
    tokens = tokens - 1
else
    retry = math.ceil((1 - tokens) / refill)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'time', string.format('%.0f', math.max(last, now)))
redis.call('PEXPIRE', KEYS[1], math.ceil(1000 * capacity / refill))
return retry
