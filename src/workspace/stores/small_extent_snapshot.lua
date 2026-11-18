-- KEYS contains the namespace index, then one generation key per layer.
-- ARGV contains a logical-key offset, then inclusive/exclusive range bounds.
local offset = tonumber(ARGV[1])
local snapshot = {}
for layer = 1, #KEYS - 1 do
    local generation_key = KEYS[layer + 1]
    if redis.call('STRLEN', generation_key) > 16 then
        return redis.error_reply('invalid extent generation size')
    end
    local first, last = ARGV[2 * layer], ARGV[2 * layer + 1]
    local keys = redis.call('ZRANGEBYLEX', KEYS[1], first, last, 'LIMIT', 0, 5)
    if #keys > 4 then return false end
    local rows = {}
    for index, key in ipairs(keys) do
        if #key - offset > 256 or redis.call('STRLEN', key) > 1024 then
            return false
        end
        local value = redis.call('GET', key)
        if not value then return redis.error_reply('missing indexed extent') end
        rows[index] = {string.sub(key, offset + 1), value}
    end
    snapshot[layer] = {redis.call('GET', generation_key), rows}
end
return snapshot
