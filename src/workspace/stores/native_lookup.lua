-- The two dentry keys and layer keys are ordered head first, then base.
for layer = 1, 2 do
    local size = redis.pcall('STRLEN', KEYS[layer])
    if type(size) ~= 'number' or size > 1024 then return false end
end
local dentries = redis.call('MGET', KEYS[1], KEYS[2])
local row = dentries[1] or dentries[2]
-- The v1 bincode Put tail contains op(u32), Some(ino), Some(kind), sequence.
-- Rust decodes both complete rows and verifies the selected identity. Unknown
-- shapes use the ordinary lookup; no data or permission decision uses a hint.
if not row or #row ~= 71 + tonumber(ARGV[1]) or string.sub(row, 1, 8) ~= 'BWSKV001'
    or string.sub(row, -23, -19) ~= string.char(0, 0, 0, 0, 1)
    or string.sub(row, -10, -9) ~= string.char(1, 0) then
    return {dentries, false, {}}
end
local raw_ino = string.sub(row, -18, -11)
local high = string.byte(raw_ino, 8)
if high >= 128 or raw_ino == string.rep(string.char(0), 8) then
    return {dentries, false, {}}
end
-- Format the signed-order key one byte at a time to retain all 63 inode bits.
local hex = {string.format('%02x', high + 128)}
for i = 7, 1, -1 do hex[#hex + 1] = string.format('%02x', string.byte(raw_ino, i)) end
local key_ino = table.concat(hex)
local points = {KEYS[3], KEYS[4]}
for layer = 1, 2 do
    points[#points + 1] = ARGV[2 * layer] .. key_ino
    local prefix = ARGV[2 * layer + 1] .. key_ino .. '/'
    for acl = 6, 8 do points[#points + 1] = prefix .. ARGV[acl] end
end
local total = 0
for _, key in ipairs(points) do
    local size = redis.pcall('STRLEN', key)
    if type(size) ~= 'number' then return {dentries, false, {}} end
    total = total + size
    if size > 4096 or total > 16384 then return {dentries, false, {}} end
end
return {dentries, raw_ino, redis.call('MGET', unpack(points))}
