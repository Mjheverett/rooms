-- Shared by every Rooms script. ARGV[1] is always the key prefix.
local prefix = ARGV[1]

local function now_ms()
    local time = redis.call('TIME')
    return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end

local function open_rooms()
    return prefix .. 'open'
end

local function members_of(room)
    return prefix .. 'room:' .. room .. ':members'
end

local function names_of(room)
    return prefix .. 'room:' .. room .. ':names'
end

local function events_of(room)
    return prefix .. 'room:' .. room .. ':events'
end

local function place_of(guest)
    return prefix .. 'guest:' .. guest
end

-- Holds the Guest's current connection, and is their presence: it expires unless heartbeats keep it alive.
local function presence_of(guest)
    return prefix .. 'guest:' .. guest .. ':presence'
end

-- Connected Guests, scored by when their presence runs out unless a heartbeat arrives first.
local function heartbeat_deadlines()
    return prefix .. 'heartbeat_deadlines'
end

-- Reconnecting Guests, scored by when their grace period ends.
local function grace_deadlines()
    return prefix .. 'grace_deadlines'
end

local function publish(room, event)
    redis.call('PUBLISH', events_of(room), cjson.encode(event))
end

-- Whichever node holds the Guest's current connection to the Room ends it when it hears this. `replaced`
-- tells the client not to reconnect, since a newer connection or another Room has taken over.
local function end_connection(guest, room, reason)
    local connection = redis.call('GET', presence_of(guest))
    if connection then
        publish(room, { type = 'ended', guest = guest, connection = connection, reason = reason })
    end
end

local function forget_deadlines(guest)
    redis.call('ZREM', heartbeat_deadlines(), guest)
    redis.call('ZREM', grace_deadlines(), guest)
end

local function member(room, guest)
    return { id = guest, name = redis.call('HGET', names_of(room), guest) }
end

-- The place stays held and counts towards Capacity until the Guest Reconnects or the grace period ends.
local function start_grace(guest, room, grace_period)
    redis.call('DEL', presence_of(guest))
    redis.call('ZREM', heartbeat_deadlines(), guest)
    redis.call('ZADD', grace_deadlines(), now_ms() + grace_period, guest)
    publish(room, { type = 'presence', change = 'reconnecting', member = member(room, guest) })
end

-- Only the first call for a Room removes it from the open set, so a Room closes exactly once.
local function close(room)
    if redis.call('ZREM', open_rooms(), room) == 0 then
        return 0
    end
    for _, guest in ipairs(redis.call('SMEMBERS', members_of(room))) do
        redis.call('DEL', place_of(guest), presence_of(guest))
        forget_deadlines(guest)
    end
    redis.call('DEL', members_of(room), names_of(room))
    return 1
end

local function leave(guest)
    local room = redis.call('GET', place_of(guest))
    if not room then
        return
    end
    local name = redis.call('HGET', names_of(room), guest)
    redis.call('DEL', place_of(guest), presence_of(guest))
    forget_deadlines(guest)
    redis.call('HDEL', names_of(room), guest)
    redis.call('SREM', members_of(room), guest)
    if name then
        publish(room, { type = 'presence', change = 'left', member = { id = guest, name = name } })
    end
    if redis.call('SCARD', members_of(room)) == 0 then
        close(room)
    end
end

local function holds_place(guest, room)
    return redis.call('GET', place_of(guest)) == room
end

-- Members who are connected or reconnecting, as triples of id, display name and whether they're reconnecting.
local function present_members(room)
    local present = {}
    for _, guest in ipairs(redis.call('SMEMBERS', members_of(room))) do
        local name = redis.call('HGET', names_of(room), guest)
        local reconnecting = redis.call('ZSCORE', grace_deadlines(), guest) ~= false
        if name and (reconnecting or redis.call('EXISTS', presence_of(guest)) == 1) then
            table.insert(present, guest)
            table.insert(present, name)
            table.insert(present, reconnecting and '1' or '0')
        end
    end
    return present
end

local function lifetime_left(room)
    local closes_at = redis.call('ZSCORE', open_rooms(), room)
    if not closes_at then
        return nil
    end
    return math.max(0, tonumber(closes_at) - now_ms())
end

-- Nothing about a Room outlives its Lifetime, even if no node is left to close it.
local function keep_until_room_closes(key, room)
    local closes_at = redis.call('ZSCORE', open_rooms(), room)
    redis.call('PEXPIREAT', key, closes_at)
    if redis.call('PTTL', open_rooms()) < 0 then
        redis.call('PEXPIREAT', open_rooms(), closes_at)
    else
        redis.call('PEXPIREAT', open_rooms(), closes_at, 'GT')
    end
end
