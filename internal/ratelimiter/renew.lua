local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local ttl = tonumber(ARGV[1])
for i = 1, #KEYS do
	redis.call('ZADD', KEYS[i], now + ttl, ARGV[i + 1])
	redis.call('PEXPIRE', KEYS[i], ttl)
end
return #KEYS
