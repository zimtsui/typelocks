type Waiter = [PromiseWithResolvers<void>, AbortSignal];


export abstract class RWLockBase {
    protected readers = new Set<Waiter>();
    protected writers = new Set<Waiter>();
    protected reading = 0;
    protected writing = false;

    public isAcquiredRead(): boolean {
        this.flush();
        return !!this.reading;
    }

    public isAcquiredWrite(): boolean {
        this.flush();
        return this.writing;
    }

    public async acquireRead(signal?: AbortSignal): Promise<void> {
        signal?.throwIfAborted();
        using dk = new DisposableStack();
        const pwr = Promise.withResolvers<void>();
        const reader: Waiter = [pwr, signal ?? new AbortController().signal];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                this.readers.delete(reader);
                pwr.reject(signal.reason);
            },
            listener => signal.removeEventListener('abort', listener),
        ));
        this.readers.add(reader);
        this.flush();
        await pwr.promise;
    }

    /**
     * @throws {@link RangeError}
     */
    public abstract acquireReadSync(): void;

    public abstract acquireReadTry(): void;

    public async acquireWrite(signal?: AbortSignal): Promise<void> {
        signal?.throwIfAborted();
        using dk = new DisposableStack();
        const pwr = Promise.withResolvers<void>();
        const writer: Waiter = [pwr, signal ?? new AbortController().signal];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                this.writers.delete(writer);
                pwr.reject(signal.reason);
                this.flush();
            },
            listener => signal.removeEventListener('abort', listener),
        ));
        this.writers.add(writer);
        this.flush();
        await pwr.promise;
    }

    /**
     * @throws {@link RangeError}
     */
    public acquireWriteSync(): void {
        this.flush();
        if (!this.writing && !this.reading) {} else throw new RangeError();
        this.writing = true;
    }

    public acquireWriteTry(): void {
        this.flush();
        if (!this.writing && !this.reading) this.writing = true;
    }

    /**
     * @throws {@link RangeError}
     */
    public releaseRead(): void {
        if (this.reading) {} else throw new RangeError();
        this.reading--;
        this.flush();
    }

    public releaseReadTry(): void {
        this.flush();
        if (this.reading) {
            this.reading--;
            this.flush();
        }
    }

    /**
     * @throws {@link RangeError}
     */
    public releaseWrite(): void {
        if (this.writing) {} else throw new RangeError();
        this.writing = false;
        this.flush();
    }

    public releaseWriteTry(): void {
        this.flush();
        if (this.writing) {
            this.writing = false;
            this.flush();
        }
    }

    public abort(e: unknown): void {
        const readers = this.readers;
        const writers = this.writers;
        this.readers = new Set();
        this.writers = new Set();
        for (const [pwr] of readers) pwr.reject(e);
        for (const [pwr] of writers) pwr.reject(e);
    }

    /**
     * @throws {@link RangeError}
     */
    public switch(): void {
        if (this.writing) {} else throw new RangeError();
        this.writing = false;
        this.reading = 1;
        this.flush();
    }

    protected abstract flush(): void;

    protected grantReaders(): void {
        for (const reader of this.readers) {
            const [pwr, signal] = reader;
            this.readers.delete(reader);
            if (signal.aborted) continue;
            this.reading++;
            pwr.resolve();
        }
    }

    protected grantWriter(writer = this.peekWriter()): void {
        if (writer === null) return;
        const [pwr] = writer;
        this.writers.delete(writer);
        this.writing = true;
        pwr.resolve();
    }

    protected peekWriter(): Waiter | null {
        for (const writer of this.writers) {
            const [, signal] = writer;
            if (!signal.aborted) return writer;
            this.writers.delete(writer);
        }
        return null;
    }

    public async acquireReadRaii(signal?: AbortSignal): Promise<Disposable> {
        await this.acquireRead(signal);
        return {
            [Symbol.dispose]: (): void => {
                this.releaseRead();
            },
        };
    }

    /**
     * @throws {@link RangeError}
     */
    public acquireReadRaiiSync(): Disposable {
        this.acquireReadSync();
        return {
            [Symbol.dispose]: (): void => {
                this.releaseRead();
            },
        };
    }

    public async acquireWriteRaii(signal?: AbortSignal): Promise<Disposable> {
        await this.acquireWrite(signal);
        return {
            [Symbol.dispose]: (): void => {
                this.releaseWrite();
            },
        };
    }

    /**
     * @throws {@link RangeError}
     */
    public acquireWriteRaiiSync(): Disposable {
        this.acquireWriteSync();
        return {
            [Symbol.dispose]: (): void => {
                this.releaseWrite();
            },
        };
    }
}
