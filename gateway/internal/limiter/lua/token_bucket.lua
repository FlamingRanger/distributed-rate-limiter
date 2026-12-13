-- Token bucket with lazy refill, executed atomically inside Redis.
--
-- KEYS[1]: rate limit key (e.g. "rl:tb:pro:user_42:/v1/search")
-- ARGV[1]: capacity (burst size)
-- ARGV[2]: refill_rate_per_ms (tokens added per millisecond)
-- ARGV[3]: requested tokens (usually 1)
--
-- Uses Redis server time so clock skew between gateway replicas cannot
-- cause drift or double-spend.
--
-- Returns: {allowed (1|0), remaining_tokens, retry_after_ms, reset_ms}
--   reset_ms = milliseconds until the bucket is completely full again.

local time = redis.call('TIME')
local now_ms = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)

local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'last_refill_ms')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if not tokens or not last_refill then
    tokens = capacity
    last_refill = now_ms
else
    local elapsed_ms = math.max(0, now_ms - last_refill)
    tokens = math.min(capacity, tokens + (elapsed_ms * refill_rate))
    last_refill = now_ms
end

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local deficit = requested - tokens
    retry_after_ms = math.ceil(deficit / refill_rate)
end

local reset_ms = math.ceil((capacity - tokens) / refill_rate)

redis.call('HSET', KEYS[1], 'tokens', tokens, 'last_refill_ms', last_refill)

-- Keep the key for twice the time a full refill takes, so idle users are
-- evicted automatically but active ones never lose state.
local ttl_sec = math.ceil((capacity / refill_rate) / 1000) * 2
redis.call('EXPIRE', KEYS[1], math.max(1, ttl_sec))

return {allowed, math.floor(tokens), retry_after_ms, reset_ms}