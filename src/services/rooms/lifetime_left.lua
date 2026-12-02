-- ARGV: prefix, guest, Room. Returns the Room's Lifetime left in ms, or nil.
local guest, room = ARGV[2], ARGV[3]

if not holds_place(guest, room) then
    return nil
end

return lifetime_left(room)
