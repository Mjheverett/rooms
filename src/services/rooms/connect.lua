-- ARGV: prefix, guest, display name, Room, connection, presence TTL in ms.
-- Returns the Room's present Members as alternating ids and display names, or nil.
local guest, name, room, connection, presence_ttl = ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6]

if not holds_place(guest, room) then
    return nil
end
local left = lifetime_left(room)
if not left or left == 0 then
    return nil
end

-- A second tab takes over the Member rather than arriving as a new one.
local arriving = redis.call('EXISTS', presence_of(guest)) == 0
end_connection(guest, room)
redis.call('SET', presence_of(guest), connection, 'PX', presence_ttl)
redis.call('HSET', names_of(room), guest, name)
keep_until_room_closes(names_of(room), room)
if arriving then
    publish(room, { type = 'presence', change = 'joined', member = { id = guest, name = name } })
end

return present_members(room)
