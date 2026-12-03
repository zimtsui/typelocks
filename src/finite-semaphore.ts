type Consumer<T> = [PromiseWithResolvers<T>, AbortSignal];
type Producer<T> = [PromiseWithResolvers<void>, AbortSignal, T];


export class FiniteSemaphore<T> implements AsyncIterableIterator<T, never, void> {
    protected consumers = new Set<Consumer<T>>();
    protected producers = new Set<Producer<T>>();
    protected products: T[] = [];

    public constructor(protected capacity: number) {
        if (Number.isSafeInteger(this.capacity) && this.capacity >= 0) {} else throw new Error();
    }

    public getSize(): number {
        return this.products.length;
    }

    protected flush(): void {
        const consumers = this.consumers.values();
        while (this.products.length) {
            const consumer = this.peekConsumer(consumers);
            if (consumer === null) break;
            this.grantConsumer(consumer, this.products.shift()!);
        }
        for (const producer of this.producers) {
            if (!this.consumers.size) break;
            const [, signal] = producer;
            if (signal.aborted) {
                this.producers.delete(producer);
                continue;
            }
            const consumer = this.peekConsumer(consumers);
            if (consumer === null) break;
            const [pwr] = consumer;
            this.consumers.delete(consumer);
            const x = this.grantProducer(producer);
            pwr.resolve(x);
        }
        const producers = this.producers.values();
        while (this.products.length < this.capacity) {
            const producer = this.peekProducer(producers);
            if (producer === null) break;
            this.products.push(producer[2]);
            this.grantProducer(producer);
        }
    }

    public async decrease(signal?: AbortSignal): Promise<T> {
        signal?.throwIfAborted();
        using dk = new DisposableStack();
        const pwr = Promise.withResolvers<T>();
        const consumer: Consumer<T> = [pwr, signal ?? new AbortController().signal];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                this.consumers.delete(consumer);
                pwr.reject(signal.reason);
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
        if (this.products.length > 0) {
            const x = this.products.shift()!;
            this.flush();
            return x;
        }
        const producer = this.peekProducer();
        if (producer === null) throw new RangeError();
        return this.grantProducer(producer);
    }

    public async increase(x: T, signal?: AbortSignal): Promise<void> {
        signal?.throwIfAborted();
        using dk = new DisposableStack();
        const pwr = Promise.withResolvers<void>();
        const producer: Producer<T> = [pwr, signal ?? new AbortController().signal, x];
        signal?.addEventListener('abort', dk.adopt(
            () => {
                this.producers.delete(producer);
                pwr.reject(signal.reason);
            },
            listener => signal.removeEventListener('abort', listener),
        ));
        this.producers.add(producer);
        this.flush();
        await pwr.promise;
    }

    /**
     * @throws {@link RangeError}
     */
    public increaseSync(x: T): void {
        this.flush();
        if (this.products.length < this.capacity) {
            this.products.push(x);
            this.flush();
            return;
        }
        const consumer = this.peekConsumer();
        if (consumer === null) throw new RangeError();
        this.grantConsumer(consumer, x);
    }

    public async next(): Promise<IteratorYieldResult<T>> {
        return {
            done: false,
            value: await this.decrease(),
        };
    }

    public abort(e: unknown): void {
        for (const [pwr] of this.consumers) pwr.reject(e);
        for (const [pwr] of this.producers) pwr.reject(e);
        this.consumers.clear();
        this.producers.clear();
    }

    public [Symbol.asyncIterator]() {
        return this;
    }

    private peekConsumer(consumers: Iterable<Consumer<T>> = this.consumers): Consumer<T> | null {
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

    private peekProducer(producers: Iterable<Producer<T>> = this.producers): Producer<T> | null {
        for (const producer of producers) {
            const [, signal] = producer;
            if (!signal.aborted) return producer;
            this.producers.delete(producer);
        }
        return null;
    }

    private grantProducer(producer: Producer<T>): T {
        const [pwr, , x] = producer;
        this.producers.delete(producer);
        pwr.resolve();
        return x;
    }
}

export namespace FiniteSemaphore {

    export class Void extends FiniteSemaphore<void> {
        public constructor(capacity: number, initialSize: number = 0) {
            super(capacity);
            if (Number.isSafeInteger(initialSize) && initialSize >= 0 && initialSize <= capacity) {} else
                throw new Error('Invalid initial size.');
            while (initialSize--) this.increase();
        }

        public async decreaseRaii(signal?: AbortSignal): Promise<AsyncDisposable> {
            await this.decrease(signal);
            return {
                [Symbol.asyncDispose]: async (): Promise<void> => {
                    await this.increase();
                },
            };
        }

        /**
         * @throws {@link RangeError}
         */
        public decreaseRaiiSync(): AsyncDisposable {
            this.decreaseSync();
            return {
                [Symbol.asyncDispose]: async (): Promise<void> => {
                    await this.increase();
                },
            };
        }

        public async increaseRaii(signal?: AbortSignal): Promise<AsyncDisposable> {
            await this.increase(undefined, signal);
            return {
                [Symbol.asyncDispose]: async (): Promise<void> => {
                    await this.decrease();
                },
            };
        }

        /**
         * @throws {@link RangeError}
         */
        public increaseRaiiSync(): AsyncDisposable {
            this.increaseSync();
            return {
                [Symbol.asyncDispose]: async (): Promise<void> => {
                    await this.decrease();
                },
            };
        }
    }

}
