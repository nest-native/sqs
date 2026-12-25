/** The message the sample exchanges. */
export interface Payment {
  id: string;
  amount: number;
}

/** A failure that no retry can fix: the message itself is wrong. */
export class InvalidPaymentError extends Error {
  override readonly name = 'InvalidPaymentError';
}

/** The payment is known to be a duplicate, so there is nothing left to do. */
export class DuplicatePaymentError extends Error {
  override readonly name = 'DuplicatePaymentError';
}
