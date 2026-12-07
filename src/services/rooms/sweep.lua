-- ARGV: prefix, grace period in ms. Any node may run this, as often as it likes.
-- Members whose heartbeats stopped, such as everyone on a crashed node, start their grace period, and
-- Members whose grace period ended without a Reconnect leave.
local grace_period = tonumber(ARGV[2])
local now = now_ms()

for _, guest in ipairs(redis.call('ZRANGEBYSCORE', heartbeat_deadlines(), '-inf', now)) do
    local room = redis.call('GET', place_of(guest))
    if room then
        -- A node that's only slow still holds the socket, so it ends it and the client Reconnects.
        end_connection(guest, room, 'lost')
        start_grace(guest, room, grace_period)
    else
        forget_deadlines(guest)
    end
end

for _, guest in ipairs(redis.call('ZRANGEBYSCORE', grace_deadlines(), '-inf', now)) do
    leave(guest)
    forget_deadlines(guest)
end

return 0
