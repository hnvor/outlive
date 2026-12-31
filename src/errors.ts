/**
 * This worker must stop executing the run, but the run itself has not failed:
 * it was suspended, taken over by another worker, or the database is unreachable.
 */
export class Interrupted extends Error {
  constructor(readonly reason: 'suspended' | 'lease_lost' | 'store_unavailable', cause?: unknown) {
    super(`run interrupted: ${reason}`, { cause });
    this.name = 'Interrupted';
  }
}

/** A step threw on every allowed attempt. The workflow may catch this. */
export class StepFailed extends Error {
  constructor(readonly step: string, message: string) {
    super(message);
    this.name = 'StepFailed';
  }
}

/** The code took a different path than the one recorded in the journal. */
export class NonDeterminism extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NonDeterminism';
  }
}

export class BudgetExceeded extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BudgetExceeded';
  }
}

/**
 * Throw this from an `ifUncertain: 'stop'` step when the effect definitely did
 * not happen (connection refused, validation error). It makes a retry safe.
 */
export class NotSent extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'NotSent';
  }
}
