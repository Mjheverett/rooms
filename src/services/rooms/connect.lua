-- ARGV: prefix, guest, display name, Room, connection, presence TTL in ms.
-- Returns the Room's present Members as triples of id, display name and reconnecting, or nil.
local guest, name, room, connection, presence_ttl = ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6]

if not holds_place(guest, room) then
    return nil
end
local left = lifetime_left(room)
if not left or left == 0 then
    return nil
end

-- A second tab takes over the Member rather than arriving as a new one, and so does a Reconnect.
local arriving = redis.call('HEXISTS', names_of(room), guest) == 0
local reconnecting = redis.call('ZREM', grace_deadlines(), guest) == 1
end_connection(guest, room, 'replaced')
redis.call('SET', presence_of(guest), connection, 'PX', presence_ttl)
redis.call('ZADD', heartbeat_deadlines(), now_ms() + presence_ttl, guest)
redis.call('HSET', names_of(room), guest, name)
keep_until_room_closes(names_of(room), room)
if arriving then
    publish(room, { type = 'presence', change = 'joined', member = { id = guest, name = name } })
elseif reconnecting then
    publish(room, { type = 'presence', change = 'reconnected', member = { id = guest, name = name } })
end

return present_members(room)
