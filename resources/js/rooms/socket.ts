export interface Guest {
    id: string;
    name: string;
}

export interface Message {
    from: Guest;
    body: string;
}

export type Presence =
    | { change: 'members'; members: Guest[] }
    | { change: 'joined'; member: Guest }
    | { change: 'left'; member: Guest };

export type ServerFrame = ({ type: 'message' } & Message) | ({ type: 'presence' } & Presence) | { type: 'room_closed' };

export type Status = 'connecting' | 'open' | 'closed' | 'room_closed';

export interface RoomState {
    status: Status;
    messages: Message[];
    members: Guest[];
}

/**
 * One live connection to a Room, kept outside React so a component mounting twice
 * in development never opens a second socket.
 */
export class RoomSocket {
    private socket: WebSocket | null = null;
    private state: RoomState = { status: 'connecting', messages: [], members: [] };
    private listeners = new Set<() => void>();
    private holders = 0;

    constructor(private readonly room: string) {}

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
        if (this.socket) return;

        this.state = { status: 'connecting', messages: [], members: [] };

        const scheme = location.protocol === 'https:' ? 'wss' : 'ws';
        const socket = new WebSocket(`${scheme}://${location.host}/rooms/${this.room}/socket`);
        socket.addEventListener('open', () => this.update({ status: 'open' }));
        socket.addEventListener('close', () => {
            if (this.socket === socket) this.socket = null;
            if (this.state.status !== 'room_closed') this.update({ status: 'closed' });
        });
        socket.addEventListener('message', (event) => this.receive(JSON.parse(event.data) as ServerFrame));
        this.socket = socket;
    }

    send(body: string): void {
        this.socket?.send(JSON.stringify({ type: 'message', body }));
    }

    close(): void {
        this.socket?.close();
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
function present(members: Guest[], presence: Presence): Guest[] {
    switch (presence.change) {
        case 'members':
            return presence.members;
        case 'joined':
            return [...members.filter((member) => member.id !== presence.member.id), presence.member];
        case 'left':
            return members.filter((member) => member.id !== presence.member.id);
    }
}

const sockets = new Map<string, RoomSocket>();

export function roomSocket(room: string): RoomSocket {
    let socket = sockets.get(room);
    if (!socket) {
        socket = new RoomSocket(room);
        sockets.set(room, socket);
    }
    return socket;
}

export function forgetRoomSocket(room: string): void {
    sockets.get(room)?.close();
    sockets.delete(room);
}
