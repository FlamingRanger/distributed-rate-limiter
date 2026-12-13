-- Sliding window counter, executed atomically inside Redis.
-- Estimated count = previous_window_count * (1 - elapsed_fraction) + current_window_count
--
-- KEYS[1]: base key (e.g. "rl:sw:anon:ip_1.2.3.4:/v1/data")
-- ARGV[1]: max requests per window
-- ARGV[2]: window size in milliseconds
--
-- Returns: {allowed (1|0), remaining, retry_after_ms, reset_ms}
--   reset_ms = milliseconds until the current window ends.

local time = redis.call('TIME')
local now_ms = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)

local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])

local curr_win = math.floor(now_ms / window_ms)
local prev_win = curr_win - 1
local elapsed_in_win = now_ms % window_ms
local prev_weight = 1.0 - (elapsed_in_win / window_ms)
local reset_ms = window_ms - elapsed_in_win

local curr_key = KEYS[1] .. ":" .. curr_win
local prev_key = KEYS[1] .. ":" .. prev_win

local prev_count = tonumber(redis.call('GET', prev_key) or "0")
local curr_count = tonumber(redis.call('GET', curr_key) or "0")

local estimated_count = (prev_count * prev_weight) + curr_count

if estimated_count + 1 <= limit then
    curr_count = redis.call('INCR', curr_key)
    redis.call('PEXPIRE', curr_key, window_ms * 2)
    local remaining = math.max(0, math.floor(limit - (prev_count * prev_weight + curr_count)))
    return {1, remaining, 0, reset_ms}
else
    return {0, 0, reset_ms, reset_ms}
end