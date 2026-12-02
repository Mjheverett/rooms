# Rooms

Short-lived live rooms where people gather and exchange messages in real time.

## Language

**Room**:
A short-lived space with a limited number of places, where Members exchange Messages. It opens when needed and closes when its Lifetime runs out or its last Member leaves, whichever comes first. A closed Room never reopens.
_Avoid_: Lobby, channel, chat

**Capacity**:
The most Members a Room can hold at once, including Members waiting to Reconnect. Every Room has the same Capacity.
_Avoid_: Size, limit, slots

**Join**:
Asking to be placed in a Room. You go to the open Room with the most Lifetime left that has space and at least half its Lifetime remaining, and a new Room opens if none qualifies. People don't pick a specific Room.
_Avoid_: Enter, matchmake, quick-join

**Lifetime**:
The fixed length of time a Room stays open, counted from when it opens. Every Room has the same Lifetime. The Room closes when it runs out, even with Members still present.
_Avoid_: TTL, duration, expiry

**History**:
Every Message sent in a Room since it opened, in order. It exists only as long as the Room.
_Avoid_: Log, transcript, backlog

**Member**:
A Guest currently present in a Room. A Guest is a Member of at most one Room at a time.
_Avoid_: Participant, subscriber, client

**Leave**:
Stopping being a Member of a Room, which frees the place. Navigating away, closing the tab or Joining again is an immediate Leave. A lost connection becomes a Leave only if the Guest doesn't Reconnect in time. Leaving is final: coming back means Joining again.
_Avoid_: Disconnect, exit, drop

**Reconnect**:
Coming back to the same Room as the same Member after an unintended connection loss, within a short grace period, and catching up on the Messages missed. Until then, the place is held, the Member is still shown as reconnecting, and the Room stays open. A crashed server counts as a lost connection for everyone on it.
_Avoid_: Rejoin, resume, retry

**Guest**:
A person identified only by a display name chosen once per browser session, with no account. Display names don't have to be unique.
_Avoid_: Anonymous user, visitor

**Message**:
Something a Member sends to a Room, seen by every Member in the Room's single agreed order. Chat text is the only kind for now.
_Avoid_: Event, action, post
