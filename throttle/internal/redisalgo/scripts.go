package redisalgo

// Every script derives time from redis.call('TIME') unless the script name
// explicitly says caller_clock. Caller-supplied timestamps are a documented
// hazard and exist only as a negative control.

const luaFixedWindow = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local bucket = math.floor(now / window)
local k = KEYS[1] .. ':' .. bucket
local count = redis.call('INCR', k)
if count == 1 then
  redis.call('PEXPIRE', k, window * 2)
end
local reset = window - (now % window)
if count > limit then
  return {0, 0, reset}
end
return {1, limit - count, reset}
`

const luaTokenBucket = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local capacity = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
local rate = capacity / window
tokens = math.min(capacity, tokens + elapsed * rate)
local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], window * 2)
local reset = 0
if rate > 0 then reset = math.ceil((capacity - tokens) / rate) end
return {allowed, math.floor(tokens), reset}
`

const luaTokenBucketCallerClock = `
local now = tonumber(ARGV[4])
local capacity = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
local rate = capacity / window
tokens = math.min(capacity, tokens + elapsed * rate)
local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], window * 2)
local reset = 0
if rate > 0 then reset = math.ceil((capacity - tokens) / rate) end
return {allowed, math.floor(tokens), reset}
`

const luaSlidingCounter = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local bucket = math.floor(now / window)
local curKey = KEYS[1] .. ':' .. bucket
local prevKey = KEYS[1] .. ':' .. (bucket - 1)
local cur = tonumber(redis.call('GET', curKey) or '0')
local prev = tonumber(redis.call('GET', prevKey) or '0')
local elapsed = now % window
local weight = 1 - (elapsed / window)
local estimated = prev * weight + cur
local reset = window - elapsed
if estimated >= limit then
  return {0, 0, reset}
end
redis.call('INCR', curKey)
redis.call('PEXPIRE', curKey, window * 2)
local remaining = math.floor(limit - estimated - 1)
if remaining < 0 then remaining = 0 end
return {1, remaining, reset}
`

const luaSlidingLog = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
  local reset = window
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  if oldest[2] then reset = window - (now - tonumber(oldest[2])) end
  return {0, 0, reset}
end
local seq = redis.call('INCR', KEYS[2])
redis.call('ZADD', KEYS[1], now, tostring(now) .. ':' .. seq)
redis.call('PEXPIRE', KEYS[1], window * 2)
redis.call('PEXPIRE', KEYS[2], window * 2)
return {1, limit - count - 1, window}
`
