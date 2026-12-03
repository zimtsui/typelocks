import { RWLockBase } from './rwlock-base.ts';


/**
 * Write starvation
 */
export class RWLock extends RWLockBase {
    protected flush(): void {
        if (this.writing) return;
        this.grantReaders();
        if (!this.reading) this.grantWriter();
    }

    public override acquireReadSync(): void {
        this.flush();
        if (!this.writing) {} else throw new RangeError();
        this.reading++;
    }

    public override acquireReadTry(): void {
        this.flush();
        if (!this.writing) this.reading++;
    }
}
