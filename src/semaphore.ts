type Consumer<T> = [PromiseWithResolvers<T>, AbortSignal];


export class Semaphore<T> implements AsyncIterableIterator<T, never, void> {
    protected consumers = new Set<Consumer<T>>();
    protected products: T[] = [];

    protected flush(): void {
        const consumers = this.consumers.values();
        while (this.products.length) {
            const consumer = this.peekConsumer(consumers);
            if (consumer === null) break;
            this.grantConsumer(consumer, this.products.shift()!);
        }
    }

    public getSize(): number {
        return this.products.length;
    }

    public async decrease(signal?: AbortSignal): Promise<T> {
        using dk = new DisposableStack();
        signal?.throwIfAborted();
        const pwr = Promise.withResolvers<T>();
        const consumer: Consumer<T> = [pwr, signal ?? new AbortController().signal];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                pwr.reject(signal?.reason);
                this.consumers.delete(consumer);
            },
            listener => signal.removeEventListener('abort', listener),
        ));
        this.consumers.add(consumer);
        this.flush();
        return await pwr.promise;
    }

    /**
     * @throws {@link RangeError}
     */
    public decreaseSync(): T {
        this.flush();
        if (this.products.length) {} else throw new RangeError();
        return this.products.shift()!;
    }

    public increase(x: T): void {
        this.products.push(x);
        this.flush();
    }

    public async next(): Promise<IteratorYieldResult<T>> {
        return {
            done: false,
            value: await this.decrease(),
        };
    }

    public abort(e: unknown): void {
        for (const [pwr, signal] of this.consumers)
            if (!signal.aborted) pwr.reject(e);
        this.consumers.clear();
    }

    public [Symbol.asyncIterator]() {
        return this;
    }

    private peekConsumer(consumers: Iterable<Consumer<T>>): Consumer<T> | null {
        for (const consumer of consumers) {
            const [, signal] = consumer;
            if (!signal.aborted) return consumer;
            this.consumers.delete(consumer);
        }
        return null;
    }

    private grantConsumer(consumer: Consumer<T>, x: T): void {
        const [pwr] = consumer;
        this.consumers.delete(consumer);
        pwr.resolve(x);
    }
}

export namespace Semaphore {

    export class Void extends Semaphore<void> {
        public constructor(initialSize: number = 0) {
            super();
            if (Number.isSafeInteger(initialSize) && initialSize >= 0) {} else
                throw new Error('Invalid initial size.');
            while (initialSize--) this.increase();
        }

        public async decreaseRaii(signal?: AbortSignal): Promise<Disposable> {
            await this.decrease(signal);
            return {
                [Symbol.dispose]: (): void => {
                    this.increase();
                },
            };
        }

        /**
         * @throws {@link RangeError}
         */
        public decreaseRaiiSync(): Disposable {
            this.decreaseSync();
            return {
                [Symbol.dispose]: (): void => {
                    this.increase();
                },
            };
        }
    }
}
