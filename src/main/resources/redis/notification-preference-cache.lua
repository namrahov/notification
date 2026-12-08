local incoming = ARGV[1]
local enabled = ARGV[2]
local ttl = tonumber(ARGV[3])
local current = redis.call('HGET', KEYS[1], 'revision')

-- Compare decimal strings so bigint revisions are exact beyond the Lua number range.
if current and (#current > #incoming or (#current == #incoming and current > incoming)) then
    return 0
end

if enabled == '' then
    -- A concurrent fill at the same revision already has the committed value.
    if current == incoming then
        return 0
    end
    redis.call('HSET', KEYS[1], 'revision', incoming)
    redis.call('HDEL', KEYS[1], 'enabled')
else
    redis.call('HSET', KEYS[1], 'revision', incoming, 'enabled', enabled)
end
redis.call('PEXPIRE', KEYS[1], ttl)
return 1
