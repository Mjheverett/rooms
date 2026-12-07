export interface Guest {
    id: string;
    name: string;
}

export interface PresentMember extends Guest {
    reconnecting: boolean;
}

export interface Message {
    from: Guest;
    body: string;
}

export type Presence =
    | { change: 'members'; members: PresentMember[] }
    | { change: 'joined' | 'left' | 'reconnecting' | 'reconnected'; member: Guest };

export type ServerFrame = ({ type: 'message' } & Message) | ({ type: 'presence' } & Presence) | { type: 'room_closed' };

/**
 * `reconnecting`: the connection was lost and the Member's place is held while we retry.
 * `replaced`: another tab, or a Join, took over this Member. `closed`: the Member left, or ran out of time.
 */
export type Status = 'connecting' | 'open' | 'reconnecting' | 'replaced' | 'closed' | 'room_closed';

export interface RoomState {
    status: Status;
    messages: Message[];
    members: PresentMember[];
}

/** Close codes from the server; see `room_sockets.rs`. Any other close means the connection was lost. */
const CLEAN = 1000;
const REPLACED = 4001;

const FIRST_RETRY_MS = 250;
const MAX_RETRY_MS = 4000;

/**
 * One live connection to a Room, kept outside React so a component mounting twice
 * in development never opens a second socket. It Reconnects by itself when the connection is lost.
 */
export class RoomSocket {
    private socket: WebSocket | null = null;
    private state: RoomState = { status: 'connecting', messages: [], members: [] };
    private listeners = new Set<() => void>();
    private holders = 0;
    private left = false;
    private lostAt: number | null = null;
    private retries = 0;
    private retry: ReturnType<typeof setTimeout> | null = null;

    constructor(
        private readonly room: string,
        private readonly gracePeriodMs: number,
    ) {}

    /** Keeps the socket open while held; it closes, and the Member leaves, a tick after the last release. */
    hold(): () => void {
        this.holders += 1;
        this.connect();

        return () => {
            this.holders -= 1;
            setTimeout(() => {
                if (this.holders === 0) forgetRoomSocket(this.room);
            });
        };
    }

    private connect(): void {
        if (this.socket || this.left) return;

        const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
        const socket = new WebSocket(`${scheme}://${location.host}/rooms/${this.room}/socket`);
        socket.addEventListener('open', () => {
            this.lostAt = null;
            this.retries = 0;
            this.update({ status: 'open' });
        });
        socket.addEventListener('close', (event) => {
            if (this.socket !== socket) return;
            this.socket = null;
            this.closed(event.code);
        });
        socket.addEventListener('message', (event) => this.receive(JSON.parse(event.data) as ServerFrame));
        this.socket = socket;
    }

    private closed(code: number): void {
        if (this.left || this.state.status === 'room_closed') return;
        if (code === REPLACED || code === CLEAN) {
            this.left = true;
            this.update({ status: code === REPLACED ? 'replaced' : 'closed' });
            return;
        }

        // Lost: keep trying, through whichever node answers, for as long as the server holds the place.
        this.lostAt ??= Date.now();
        if (Date.now() - this.lostAt >= this.gracePeriodMs) {
            this.left = true;
            this.update({ status: 'closed' });
            return;
        }
        this.update({ status: 'reconnecting' });
        const backoff = Math.min(MAX_RETRY_MS, FIRST_RETRY_MS * 2 ** this.retries);
        this.retries += 1;
        this.retry = setTimeout(
            () => {
                this.retry = null;
                this.connect();
            },
            backoff * (0.5 + Math.random() / 2),
        );
    }

    send(body: string): void {
        this.socket?.send(JSON.stringify({ type: 'message', body }));
    }

    /** Leaves the Room for good: the server frees the place, and this socket never reconnects. */
    leave(): void {
        this.left = true;
        if (this.retry) clearTimeout(this.retry);
        this.socket?.close(CLEAN);
        this.socket = null;
    }

    subscribe = (listener: () => void): (() => void) => {
        this.listeners.add(listener);
        return () => this.listeners.delete(listener);
    };

    snapshot = (): RoomState => this.state;

    private receive(frame: ServerFrame): void {
        if (frame.type === 'message') {
            this.update({ messages: [...this.state.messages, { from: frame.from, body: frame.body }] });
        } else if (frame.type === 'presence') {
            this.update({ members: present(this.state.members, frame) });
        } else if (frame.type === 'room_closed') {
            this.update({ status: 'room_closed' });
        }
    }

    private update(changes: Partial<RoomState>): void {
        this.state = { ...this.state, ...changes };
        this.listeners.forEach((listener) => listener());
    }
}

/** Updates are keyed by Guest id, so one that repeats what the snapshot already showed changes nothing. */
function present(members: PresentMember[], presence: Presence): PresentMember[] {
    if (presence.change === 'members') return presence.members;

    const { member } = presence;
    const others = members.filter((present) => present.id !== member.id);
    switch (presence.change) {
        case 'joined':
        case 'reconnected':
            return members.some((present) => present.id === member.id)
                ? members.map((present) => (present.id === member.id ? { ...member, reconnecting: false } : present))
                : [...members, { ...member, reconnecting: false }];
        case 'reconnecting':
            return members.map((present) => (present.id === member.id ? { ...present, reconnecting: true } : present));
        case 'left':
            return others;
    }
}

const sockets = new Map<string, RoomSocket>();

export function roomSocket(room: string, gracePeriodMs: number): RoomSocket {
    let socket = sockets.get(room);
    if (!socket) {
        socket = new RoomSocket(room, gracePeriodMs);
        sockets.set(room, socket);
    }
    return socket;
}

export function forgetRoomSocket(room: string): void {
    sockets.get(room)?.leave();
    sockets.delete(room);
}
