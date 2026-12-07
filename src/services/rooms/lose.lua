-- ARGV: prefix, guest, Room, connection, grace period in ms. The connection was lost without a clean close,
-- so the Member keeps their place while they Reconnect, unless a newer connection has taken over.
local guest, room, connection, grace_period = ARGV[2], ARGV[3], ARGV[4], tonumber(ARGV[5])

if not holds_place(guest, room) or redis.call('GET', presence_of(guest)) ~= connection then
    return 0
end

start_grace(guest, room, grace_period)

return 1
