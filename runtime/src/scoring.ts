// A message port belongs to one attempt. A callback can finish after the
// deadline or the next delivery of the same payment. It cannot settle either.
import type { ClusterOptions, RiskResult, ScoreEvent, ScoreTask } from './client.ts';

type Options = Pick<ClusterOptions, 'score' | 'scoreTimeoutMs' | 'onscore'>;

// The page and its workers share a monotonic clock, but have different
// performance.timeOrigin values. Keep timing out of the public task.
export interface ScoreRequest {
  task: ScoreTask;
  issuedAt: number;
}

export function listenForScores(port: MessagePort, options: Options, stop: AbortSignal): void {
  port.onmessage = ({ data, ports }: MessageEvent<ScoreRequest>) => {
    const reply = ports[0];
    if (reply) attempt(data, reply, options, stop);
  };
}

// A callback might relay an untrusted answer. Copy only bounded primitives.
// The pod checks the actual values, including the order of the reasons.
function encode({ score, decision, reasons }: RiskResult): string {
  if (!(Number.isFinite(score) && score >= 0 && score <= 1 && (decision === 'approve' || decision === 'decline'))) return '';
  if (!Array.isArray(reasons) || reasons.length > 10 || !reasons.every((s) => typeof s === 'string' && s.length <= 60)) return '';
  return JSON.stringify({ score, decision, reasons: [...reasons] });
}

function attempt({ task, issuedAt }: ScoreRequest, reply: MessagePort, { score, scoreTimeoutMs = 3500, onscore }: Options, stop: AbortSignal): void {
  const { paymentId, attemptId } = task;
  const controller = new AbortController();
  const notify = (outcome: ScoreEvent['outcome']) => {
    try {
      onscore?.({ paymentId, attemptId, outcome });
    } catch {
      // The observer must never delay the consumer or change the score.
    }
  };

  let answered = false;
  const local = () => done('local');
  const deadline = issuedAt - performance.timeOrigin + scoreTimeoutMs;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  function done(outcome: 'local' | 'timeout' | 'invalid' | 'candidate', candidate = ''): void {
    if (answered) return;
    answered = true;
    clearTimeout(timeout);
    stop.removeEventListener('abort', local);
    if (candidate) {
      // The pod could die before the verification comes back.
      const cleanup = setTimeout(() => reply.close(), 7000);
      reply.onmessage = ({ data }) => {
        clearTimeout(cleanup);
        reply.close();
        notify(data === true ? 'accepted' : data === 'timeout' ? 'timeout' : 'invalid');
      };
    }
    reply.postMessage(candidate);
    if (outcome !== 'candidate') {
      reply.close();
      controller.abort();
      notify(outcome);
    }
  }
  if (stop.aborted || !score) return local();
  // A suspended page can receive the request after the pod has moved on.
  const remaining = deadline - performance.now();
  if (!(remaining > 0)) return done('timeout');
  timeout = setTimeout(() => done('timeout'), Math.ceil(remaining));
  stop.addEventListener('abort', local, { once: true });
  void (async () => {
    try {
      const result = await score(task, controller.signal);
      if (performance.now() >= deadline) done('timeout');
      if (result === null) return local();
      if (answered) return notify('late');
      const candidate = encode(result);
      done(candidate ? 'candidate' : 'invalid', candidate);
    } catch {
      local();
    }
  })();
}
