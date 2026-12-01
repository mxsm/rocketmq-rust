import { useState, useSyncExternalStore } from 'react';
import { formatMessage, getLocale, useLocale, type MessageValues } from './index';
import type { MessageKey } from './messages';

/** App-owned feedback keeps its English key until display. Plain strings are verbatim details. */
export interface LocalMessage {
    key: string;
    values?: FeedbackValues;
}

type FeedbackValues = Record<string, MessageValues[string] | LocalMessage>;
export type Feedback = LocalMessage | string;
export const message = (key: MessageKey, values?: FeedbackValues): LocalMessage => ({ key, values });
export function displayFeedback(feedback: Feedback, language = getLocale()): string {
    if (typeof feedback === 'string') return feedback;
    const values: MessageValues = {};
    for (const [name, value] of Object.entries(feedback.values ?? {})) {
        if (typeof value === 'object') {
            values[name] = value === null ? '' : displayFeedback(value, language);
        } else {
            values[name] = value;
        }
    }
    return formatMessage(language, feedback.key, values);
}

export class InputError extends Error {
    readonly feedback: LocalMessage;

    constructor(key: MessageKey, values?: FeedbackValues) {
        const feedback = message(key, values);
        super(displayFeedback(feedback));
        this.feedback = feedback;
    }
}

export function caughtFeedback(error: unknown, fallback: Feedback = ''): Feedback {
    if (error instanceof InputError) return error.feedback;
    return error instanceof Error ? error.message : fallback;
}

export function useFeedback() {
    const [feedback, setFeedback] = useState<Feedback>('');
    useLocale();
    return [displayFeedback(feedback), setFeedback] as const;
}

/** Keep useSyncExternalStore snapshots stable until the underlying state or its language changes. */
export function localizedSnapshot<State, View>(read: () => State, project: (state: State) => View) {
    let previousState: State;
    let language: ReturnType<typeof getLocale>;
    let view: View;
    return () => {
        const state = read();
        if (previousState !== state || language !== getLocale()) {
            previousState = state;
            language = getLocale();
            view = project(state);
        }
        return view;
    };
}


export function useLocalizedSnapshot<T>(store: { subscribe: (listener: () => void) => () => void; getSnapshot: () => T }): T {
    useLocale();
    return useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
}
