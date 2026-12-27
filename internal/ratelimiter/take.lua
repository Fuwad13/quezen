local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]
local out, writes, refused = {}, {}, false
for i = 1, #KEYS do
	local window = tonumber(ARGV[3 * i - 2])
	local limit = tonumber(ARGV[3 * i - 1])
	local step = math.max(1, math.floor(window / limit))
	local stored = tonumber(redis.call('GET', KEYS[i]) or now)
	local tat = math.min(math.max(stored, now), now + window)
	if tat < stored then
		redis.call('SET', KEYS[i], string.format('%.0f', tat), 'PX', math.ceil(window / 1000))
	end
	local after = tat + step
	local wait = after - now - window
	if wait > 0 then
		out[i] = {0, 0, wait, tat - now}
		if ARGV[3 * i] == '1' then
			refused = true
		end
	else
		out[i] = {1, math.floor((window - (after - now)) / step), 0, after - now}
		writes[i] = after
	end
end
if not refused then
	for i = 1, #KEYS do
		if writes[i] then
			redis.call('SET', KEYS[i], string.format('%.0f', writes[i]), 'PX', math.ceil((writes[i] - now) / 1000))
		end
	end
end
return out
