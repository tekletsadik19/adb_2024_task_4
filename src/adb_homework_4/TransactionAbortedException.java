package adb_homework_4;

/**
 * Thrown inside a transaction (by the lock acquisition methods) as soon as it notices that
 * somebody asked it to abort ("lazy cancellation": the requester only sets a flag, the victim
 * unwinds itself at its next checkpoint, so it can roll back in an orderly fashion while still
 * owning its locks).
 * The stack trace is omitted on purpose: aborts are part of the normal control flow and must be cheap.
 */
public class TransactionAbortedException extends RuntimeException {
	private static final long serialVersionUID = 1L;

	public TransactionAbortedException() {
		super("transaction aborted", null, false, false);
	}
}
