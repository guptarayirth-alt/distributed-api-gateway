-- Decide whether one request may pass, and record it, as a single atomic step.
--
-- Redis runs a script from start to finish without running anything else in between. So two gateway
-- instances can never both read "1 token left" and both let a request through.
--
-- Two limits are checked together:
--   * a token bucket  (short bursts, then a steady rate)
--   * a daily quota   (resets at 00:00 UTC)
-- The request is charged to both or to neither.
--
-- KEYS[1]  hash with: tokens, ts (ms), day, used
-- ARGV     rate per second, burst size, daily quota (0 = no quota), cost of this request
-- Returns  { allowed 0/1, reason, tokens left, quota used, ms until a retry could work }

local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local quota = tonumber(ARGV[3])
local cost  = tonumber(ARGV[4])

-- Use the Redis clock. Gateway machines may disagree about the time, Redis cannot disagree with itself.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local DAY = 86400000
local today = math.floor(now / DAY)

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts', 'day', 'used')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
local used = 0
if tonumber(state[3]) == today then used = tonumber(state[4]) or 0 end

-- Add the tokens earned since the last request. If the clock moved backwards, add nothing.
if now > ts then
  tokens = tokens + (now - ts) * rate / 1000
else
  now = ts
end
if tokens > burst then tokens = burst end

local untilMidnight = (today + 1) * DAY - now
local allowed, reason, retry = 1, 'ok', 0

if quota > 0 and used + cost > quota then
  allowed, reason, retry = 0, 'quota', untilMidnight
elseif tokens < cost then
  allowed, reason = 0, 'rate'
  if rate > 0 and cost <= burst then
    retry = math.ceil((cost - tokens) * 1000 / rate)
  else
    retry = -1 -- waiting will not help
  end
else
  tokens = tokens - cost
  used = used + cost
end

redis.call('HSET', KEYS[1], 'tokens', string.format('%.17g', tokens), 'ts', now, 'day', today, 'used', used)
-- Forget idle tenants, but never before the bucket is full again and the day is over.
local refill = 0
if tokens < burst then refill = rate > 0 and math.ceil(burst * 1000 / rate) or math.huge end
if refill < 1e13 then
  redis.call('PEXPIRE', KEYS[1], math.max(refill, untilMidnight) + 60000)
else
  redis.call('PERSIST', KEYS[1])
end

return { allowed, reason, math.floor(tokens), used, retry }
