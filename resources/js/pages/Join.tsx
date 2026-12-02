import { Form } from '@inertiajs/react';

interface Props {
    guest: { id: string; name: string } | null;
}

export default function Join({ guest }: Props) {
    return (
        <div className="flex min-h-screen items-center justify-center bg-white px-6 text-[#1b1b18]">
            <main className="flex w-full max-w-sm flex-col gap-6">
                <h1 className="text-2xl font-semibold">Rooms</h1>

                {guest ? (
                    <Form action="/joins" method="post" className="flex flex-col gap-4">
                        {({ processing }) => (
                            <>
                                <p className="text-sm text-[#706f6c]">
                                    You're joining as <span className="font-medium text-[#1b1b18]">{guest.name}</span>.
                                </p>
                                <button
                                    type="submit"
                                    disabled={processing}
                                    className="rounded-md bg-[#1b1b18] px-4 py-2 text-white disabled:opacity-50"
                                >
                                    Join a room
                                </button>
                            </>
                        )}
                    </Form>
                ) : (
                    <Form action="/guest" method="post" className="flex flex-col gap-2">
                        {({ errors, processing }) => (
                            <>
                                <label htmlFor="name" className="text-sm font-medium">
                                    Display name
                                </label>
                                <input
                                    id="name"
                                    name="name"
                                    maxLength={24}
                                    required
                                    autoFocus
                                    className="rounded-md border border-[#1b1b18]/20 px-3 py-2"
                                />
                                {errors.name && <p className="text-sm text-red-600">{errors.name}</p>}
                                <button
                                    type="submit"
                                    disabled={processing}
                                    className="mt-2 rounded-md bg-[#1b1b18] px-4 py-2 text-white disabled:opacity-50"
                                >
                                    Continue
                                </button>
                            </>
                        )}
                    </Form>
                )}
            </main>
        </div>
    );
}
