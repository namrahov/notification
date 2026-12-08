local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2]) * 1000
local cooldown = tonumber(ARGV[3])
local prefix = ARGV[4]
local ttl = tonumber(ARGV[5])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local blocked_until = tonumber(redis.call('HGET', KEYS[1], 'blocked_until')) or 0

-- Each permit costs 1000 units, so elapsed milliseconds can refill at an integer rate.
if cooldown > 0 then
    blocked_until = math.max(blocked_until, now + cooldown)
    redis.call('HSET', KEYS[1], 'blocked_until', blocked_until)
    redis.call('PEXPIRE', KEYS[1], blocked_until - now + ttl)
end
if now < blocked_until then
    return blocked_until - now
end

local state = redis.call('HMGET', KEYS[1], prefix .. 'tokens', prefix .. 'refilled_at')
local tokens = tonumber(state[1]) or capacity
local refilled_at = tonumber(state[2])
-- A provider-wide cooldown drains each bucket before its next refill, including unused lanes.
if blocked_until > (refilled_at or 0) then
    tokens = 0
    refilled_at = blocked_until
end
refilled_at = refilled_at or now
tokens = math.min(capacity, tokens + math.max(0, now - refilled_at) * rate)
refilled_at = math.max(now, refilled_at)
local wait = 0
if tokens >= 1000 then
    tokens = tokens - 1000
else
    wait = math.max(0, refilled_at - now) + math.ceil((1000 - tokens) / rate)
end

redis.call('HSET', KEYS[1], prefix .. 'tokens', tokens, prefix .. 'refilled_at', refilled_at)
redis.call('PEXPIRE', KEYS[1], math.max(0, refilled_at - now) + ttl)
return wait
