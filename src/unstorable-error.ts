const unstorableErrors = new WeakSet<Error>();

/** @internal Mark an error raised while encoding or validating a Flow outcome before send. */
export function markUnstorableError<T>(error: T): T {
  if (error instanceof Error) unstorableErrors.add(error);
  return error;
}

/** @internal Whether `error` was marked as an unstorable local encoding or validation error. */
export function isMarkedUnstorableError(error: unknown): boolean {
  return error instanceof Error && unstorableErrors.has(error);
}
