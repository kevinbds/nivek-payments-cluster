import type { RiskSignals, ScoreTask } from '../../runtime/src/client.ts';
import type { ScoreRequest } from '../../runtime/src/scoring.ts';

/** The page may be suspended. Keep enough of the consumer's 9 s to score
 * locally and publish even if its timer never fires. */
const MAX_WAIT = 7000;

interface Candidate {
  text: string;
  checked(accepted: boolean): void;
}

export function submit(port: MessagePort) {
  return (paymentId: string, deviceId: string, signals: string): Promise<Candidate | undefined> => {
    const task: ScoreTask = { paymentId, deviceId, attemptId: crypto.randomUUID(), signals: JSON.parse(signals) as RiskSignals };
    const { port1, port2 } = new MessageChannel();
    return new Promise((resolve) => {
      const finish = (message: boolean | 'timeout') => {
        port1.postMessage(message);
        port1.close();
      };
      const issued = performance.now();
      const expire = () => {
        finish('timeout');
        resolve(undefined);
      };
      const timer = setTimeout(expire, MAX_WAIT);
      port1.onmessage = ({ data }) => {
        clearTimeout(timer);
        // A queued message may run before a delayed timer on a busy worker.
        if (performance.now() - issued >= MAX_WAIT) return expire();
        if (!data) {
          port1.close();
          resolve(undefined);
        } else {
          resolve({ text: data, checked: finish });
        }
      };
      const request: ScoreRequest = { task, issuedAt: performance.timeOrigin + issued };
      port.postMessage(request, [port2]);
    });
  };
}
