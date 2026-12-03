import { Mutex } from './mutex.ts';


type Listener = [PromiseWithResolvers<void>, AbortSignal];


export class ConditionVariable {
    protected listeners = new Set<Listener>();
    public mutex = new Mutex.Void();

    public async wait(signal?: AbortSignal): Promise<void> {
        signal?.throwIfAborted();
        using dk = new DisposableStack();
        this.mutex.release();
        const pwr = Promise.withResolvers<void>();
        const listener: Listener = [pwr, signal ?? new AbortController().signal];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                this.listeners.delete(listener);
                pwr.reject(signal.reason);
            },
            listener => signal.removeEventListener('abort', listener),
        ));
        this.listeners.add(listener);
        await pwr.promise;
        await this.mutex.acquire(signal);
    }

    public signal(): void {
        for (const listener of this.listeners) {
            const [pwr, signal] = listener;
            this.listeners.delete(listener);
            if (signal.aborted) continue;
            pwr.resolve();
            return;
        }
    }

    public broadcast(): void {
        for (const listener of this.listeners) {
            const [pwr, signal] = listener;
            this.listeners.delete(listener);
            if (!signal.aborted) pwr.resolve();
        }
    }

    public abort(e: unknown): void {
        this.mutex.abort(e);
        const listeners = this.listeners;
        this.listeners = new Set();
        for (const [pwr] of listeners) pwr.reject(e);
    }
}
