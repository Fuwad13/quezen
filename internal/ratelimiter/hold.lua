local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local id, limit, enforce, ttl = ARGV[1], tonumber(ARGV[2]), ARGV[3] == '1', tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local others = redis.call('ZCARD', KEYS[1])
if redis.call('ZSCORE', KEYS[1], id) then
	others = others - 1
end
local room = others < limit
if room or not enforce then
	redis.call('ZADD', KEYS[1], now + ttl, id)
	redis.call('PEXPIRE', KEYS[1], ttl)
end
return room and 1 or 0
