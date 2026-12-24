/**
 * A queue worker could not store the results of its jobs.
 *
 * The jobs in question stay claimed until their lease runs out, and then run again. That is why a
 * handler must be able to run twice.
 *
 * @example Restart the worker after a failure to store results
 * ```ts
 * const worker = queue.worker({ worker: "mailer-1" });
 * try {
 *   await worker.run(async (job) => await sendEmail("customer-42", String(job.payload)));
 * } catch (error) {
 *   if (error instanceof QueueCompletionError) console.error(`${error.completed} results were stored`);
 *   throw error;
 * }
 * ```
 */
export class QueueCompletionError extends Error {
  /** How many results were stored before the failure. */
  readonly completed: number;

  /**
   * Makes the error, for a test double.
   *
   * @param cause - Why the results could not be stored.
   * @param completed - How many were stored before.
   */
  constructor(cause: unknown, completed: number) {
    const detail = cause instanceof Error
      ? cause.message
      : typeof cause === "string"
        ? cause
        : "Queue completion failed";
    super(
      completed === 0 ? detail : `${detail} after ${completed} successful completion(s)`,
      { cause }
    );
    this.name = "QueueCompletionError";
    this.completed = completed;
  }
}
