import { RWLockBase } from './rwlock-base.ts';


/**
 * Write priority
 */
export class WRLock extends RWLockBase {
    protected flush(): void {
        if (this.writing) return;
        const writer = this.peekWriter();
        if (writer === null) this.grantReaders();
        else if (!this.reading) this.grantWriter(writer);
    }

    public override acquireReadSync(): void {
        this.flush();
        if (!this.writing && !this.writers.size) {} else throw new RangeError();
        this.reading++;
    }

    public override acquireReadTry(): void {
        this.flush();
        if (!this.writing && !this.writers.size) this.reading++;
    }
}
