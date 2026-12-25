import { setTimeout as delay } from 'node:timers/promises';

/** Wait until `condition` holds, for at most `timeoutMs`. */
export async function until(condition: () => boolean, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`Still waiting after ${timeoutMs} ms: ${condition}`);
    }
    await delay(50);
  }
}
