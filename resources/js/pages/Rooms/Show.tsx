import { Link, router } from '@inertiajs/react';
import { type FormEvent, useEffect, useState, useSyncExternalStore } from 'react';

import { type Guest, forgetRoomSocket, roomSocket } from '../../rooms/socket';

interface Props {
    room: string;
    guest: Guest;
    lifetime_left: number;
    grace_period: number;
}

export default function Show({ room, guest, lifetime_left, grace_period }: Props) {
    // Kept for the page's life, so a closed socket's last update can't build and connect a new one...
    const [socket] = useState(() => roomSocket(room, grace_period * 1000));
    const { status, messages, members } = useSyncExternalStore(socket.subscribe, socket.snapshot, socket.snapshot);
    const [draft, setDraft] = useState('');
    const secondsLeft = useCountdown(lifetime_left);

    useEffect(() => {
        const release = socket.hold();
        const leave = () => forgetRoomSocket(room);
        window.addEventListener('pagehide', leave);

        return () => {
            window.removeEventListener('pagehide', leave);
            release();
        };
    }, [socket, room]);

    useEffect(() => {
        if (status === 'room_closed') router.visit('/');
    }, [status]);

    function send(event: FormEvent) {
        event.preventDefault();
        if (!draft.trim()) return;
        socket.send(draft);
        setDraft('');
    }

    return (
        <div className="flex min-h-screen justify-center bg-white px-6 py-10 text-[#1b1b18]">
            <main className="flex w-full max-w-xl flex-col gap-4">
                <header className="flex items-center justify-between">
                    <h1 className="text-xl font-semibold">Room</h1>
                    <span className="text-sm text-[#706f6c]">
                        {guest.name} · {status} · {formatSeconds(secondsLeft)} left
                    </span>
                </header>

                <ul aria-label="Members" className="flex flex-wrap gap-2 text-sm">
                    {members.map((member) => (
                        <li key={member.id} className="rounded-full bg-[#1b1b18]/5 px-3 py-1">
                            {member.name}
                            {member.id === guest.id && <span className="text-[#706f6c]"> (you)</span>}
                            {member.reconnecting && <span className="text-[#706f6c]"> · reconnecting</span>}
                        </li>
                    ))}
                </ul>

                <ol className="flex min-h-64 flex-col gap-2 rounded-md border border-[#1b1b18]/10 p-4">
                    {messages.map((message, index) => (
                        <li key={index} className="text-sm">
                            <span className="font-medium">{message.from.name}</span>{' '}
                            <span className="text-[#706f6c]">{message.body}</span>
                        </li>
                    ))}
                </ol>

                {status === 'closed' || status === 'replaced' ? (
                    <Link href="/" className="text-sm underline">
                        {status === 'replaced' ? 'This room is open in another tab.' : "You've left this room."} Join
                        again
                    </Link>
                ) : (
                    <form onSubmit={send} className="flex gap-2">
                        <input
                            value={draft}
                            onChange={(event) => setDraft(event.target.value)}
                            disabled={status !== 'open'}
                            placeholder="Say something"
                            className="grow rounded-md border border-[#1b1b18]/20 px-3 py-2"
                        />
                        <button
                            type="submit"
                            disabled={status !== 'open'}
                            className="rounded-md bg-[#1b1b18] px-4 py-2 text-white disabled:opacity-50"
                        >
                            Send
                        </button>
                    </form>
                )}
            </main>
        </div>
    );
}

function useCountdown(seconds: number): number {
    const [left, setLeft] = useState(seconds);

    useEffect(() => {
        const endsAt = Date.now() + seconds * 1000;
        setLeft(seconds);
        const tick = setInterval(() => setLeft(Math.max(0, Math.round((endsAt - Date.now()) / 1000))), 1000);
        return () => clearInterval(tick);
    }, [seconds]);

    return left;
}

function formatSeconds(seconds: number): string {
    const minutes = Math.floor(seconds / 60);
    return `${minutes}:${String(seconds % 60).padStart(2, '0')}`;
}
