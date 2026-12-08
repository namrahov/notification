local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2]) * 1000
local cooldown = tonumber(ARGV[3])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'refilled_at', 'blocked_until')
local tokens = tonumber(state[1]) or capacity
local refilled_at = tonumber(state[2]) or now
local blocked_until = tonumber(state[3]) or 0
local wait = 0

-- Each permit costs 1000 units, so elapsed milliseconds can refill at an integer rate.
if cooldown > 0 then
    blocked_until = math.max(blocked_until, now + cooldown)
    refilled_at = blocked_until
    tokens = 0
    wait = blocked_until - now
elseif now < blocked_until then
    wait = blocked_until - now
else
    tokens = math.min(capacity, tokens + math.max(0, now - refilled_at) * rate)
    refilled_at = math.max(now, refilled_at)
    if tokens >= 1000 then
        tokens = tokens - 1000
    else
        wait = math.max(0, refilled_at - now) + math.ceil((1000 - tokens) / rate)
    end
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'refilled_at', refilled_at, 'blocked_until', blocked_until)
redis.call('PEXPIRE', KEYS[1], math.max(0, refilled_at - now) + math.max(1000, math.ceil(capacity / rate)))
return wait
