local transaction_id = ARGV[1]
local event_time = tonumber(ARGV[2])
local amount_minor = tonumber(ARGV[3])
local device_id = ARGV[4]
local country_code = ARGV[5]
local two_minute_start = event_time - 120000
local ten_minute_start = event_time - 600000
local thirty_minute_start = event_time - 1800000
local device_horizon = event_time - 2592000000
local history_ttl = 2592000

local stored_result = redis.call('HGET', KEYS[5], transaction_id)
if stored_result then
    return stored_result
end

local expired_transactions = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. thirty_minute_start)
for _, expired_id in ipairs(expired_transactions) do
    redis.call('HDEL', KEYS[2], expired_id)
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', '(' .. thirty_minute_start)

redis.call('ZADD', KEYS[1], event_time, transaction_id)
redis.call('HSET', KEYS[2], transaction_id, amount_minor)

local prior_device_time = redis.call('HGET', KEYS[3], device_id)
local is_new_device = (not prior_device_time) or (tonumber(prior_device_time) < device_horizon)
if (not prior_device_time) or tonumber(prior_device_time) < event_time then
    redis.call('HSET', KEYS[3], device_id, event_time)
end

local last_country = redis.call('HGET', KEYS[4], 'lastCountry')
local last_country_time = redis.call('HGET', KEYS[4], 'lastCountryAt')
local country_changed = last_country
    and last_country_time
    and last_country ~= country_code
    and tonumber(last_country_time) >= thirty_minute_start
    and tonumber(last_country_time) <= event_time
if (not last_country_time) or tonumber(last_country_time) < event_time then
    redis.call('HSET', KEYS[4], 'lastCountry', country_code, 'lastCountryAt', event_time)
end

local score = 0
local reasons = {}

if redis.call('EXISTS', KEYS[6]) == 1 then
    score = 100
    table.insert(reasons, 'TEMPORARY_BLOCK')
else
    local two_minute_count = redis.call('ZCOUNT', KEYS[1], two_minute_start, event_time)
    if two_minute_count >= 5 then
        score = score + 45
        table.insert(reasons, 'VELOCITY_2_MINUTES')
    end

    local ten_minute_total = 0
    local recent_transactions = redis.call('ZRANGEBYSCORE', KEYS[1], ten_minute_start, event_time)
    for _, recent_id in ipairs(recent_transactions) do
        ten_minute_total = ten_minute_total + tonumber(redis.call('HGET', KEYS[2], recent_id) or '0')
    end
    if ten_minute_total >= 2000000 then
        score = score + 35
        table.insert(reasons, 'AMOUNT_10_MINUTES')
    end

    if amount_minor >= 1000000 then
        score = score + 25
        table.insert(reasons, 'HIGH_VALUE_TRANSACTION')
    end

    if is_new_device and amount_minor >= 500000 then
        score = score + 25
        table.insert(reasons, 'NEW_DEVICE_HIGH_VALUE')
    end

    if country_changed then
        score = score + 30
        table.insert(reasons, 'COUNTRY_CHANGE_30_MINUTES')
    end
end

if score > 100 then
    score = 100
end

local decision = 'ALLOW'
if score >= 70 then
    decision = 'BLOCK'
elseif score >= 40 then
    decision = 'REVIEW'
end

if decision == 'BLOCK' then
    redis.call('PSETEX', KEYS[6], 900000, transaction_id)
end

redis.call('EXPIRE', KEYS[1], history_ttl)
redis.call('EXPIRE', KEYS[2], history_ttl)
redis.call('EXPIRE', KEYS[3], history_ttl)
redis.call('EXPIRE', KEYS[4], history_ttl)

local result = decision .. '|' .. tostring(score) .. '|' .. table.concat(reasons, ',')
redis.call('HSET', KEYS[5], transaction_id, result)
redis.call('EXPIRE', KEYS[5], history_ttl)
return result
