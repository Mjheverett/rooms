-- ARGV: prefix, guest, Room, connection. Returns the Room's Lifetime left in ms, or nil.
local guest, room, connection = ARGV[2], ARGV[3], ARGV[4]

if not holds_place(guest, room) then
    return nil
end
local left = lifetime_left(room)
if not left or left == 0 then
    return nil
end

end_connection(guest, room)
redis.call('SET', connection_of(guest), connection)
keep_until_room_closes(connection_of(guest), room)

return left
