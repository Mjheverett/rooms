-- ARGV: prefix, guest, Room, connection. Frees the place unless a newer connection has taken it over.
local guest, room, connection = ARGV[2], ARGV[3], ARGV[4]

if not holds_place(guest, room) or redis.call('GET', connection_of(guest)) ~= connection then
    return 0
end

leave(guest)

return 1
