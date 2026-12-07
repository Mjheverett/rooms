-- ARGV: prefix, presence TTL in ms, then pairs of guest and connection held by the calling node.
-- Refreshes each presence only while that connection is still the Guest's current one.
local presence_ttl = ARGV[2]

for i = 3, #ARGV, 2 do
    local guest, connection = ARGV[i], ARGV[i + 1]
    if redis.call('GET', presence_of(guest)) == connection then
        redis.call('PEXPIRE', presence_of(guest), presence_ttl)
    end
end

return 0
