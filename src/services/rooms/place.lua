-- ARGV: prefix, guest, capacity, lifetime in ms, id for a new Room.
local guest, capacity, lifetime, new_room = ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4]), ARGV[5]
local now = now_ms()

for _, overdue in ipairs(redis.call('ZRANGEBYSCORE', open_rooms(), '-inf', now)) do
    close(overdue)
end
local current = redis.call('GET', place_of(guest))
if current then
    end_connection(guest, current, 'replaced')
end
leave(guest)

local room = nil
for _, candidate in ipairs(redis.call('ZREVRANGEBYSCORE', open_rooms(), '+inf', now + lifetime / 2)) do
    if redis.call('SCARD', members_of(candidate)) < capacity then
        room = candidate
        break
    end
end
if not room then
    room = new_room
    redis.call('ZADD', open_rooms(), now + lifetime, room)
end

redis.call('SADD', members_of(room), guest)
redis.call('SET', place_of(guest), room)
keep_until_room_closes(members_of(room), room)
keep_until_room_closes(place_of(guest), room)

return room
