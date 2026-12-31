import type { RiskSignals, ScoreTask } from '../../runtime/src/client.ts';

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
      const deadline = setTimeout(() => {
        finish('timeout');
        resolve(undefined);
      }, MAX_WAIT);
      port1.onmessage = ({ data }) => {
        clearTimeout(deadline);
        if (!data) {
          port1.close();
          resolve(undefined);
        } else {
          resolve({ text: data, checked: finish });
        }
      };
      port.postMessage(task, [port2]);
    });
  };
}
