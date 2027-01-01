# A second device

A cluster starts with one node, `local`: the browser that runs it. Another browser, a phone for example, can join as a second node. It lends its
memory, runs the pods that are sent to it, and may disappear at any time. The pods there are the same programs, in the same kind of worker, and
their connections cross to the other device and back.

## Joining

The project does not know how two devices find each other. Both sides take a `MessagePort`, and the page decides what is behind it: a data channel
of WebRTC, a WebSocket, or a `MessageChannel` in a test.

On the device that runs the cluster:

```js
await cluster.join('phone', port, { kind: 'phone' });          // name, channel, labels
cluster.addEventListener('node', ({ detail }) => console.log(detail));   // joined, alive, left
```

On the other one, which loads the same build from its own origin:

```js
import { Kubelet } from './client.js';

const kubelet = await Kubelet.start({ baseUrl: '/cluster/', channel: port, memoryMiB: 128, images: ['antifraud'], onpod: console.log });
kubelet.addEventListener('end', ({ detail }) => console.log(detail));    // once, with the reason
```

`kubelet.stop()` says goodbye first. `kubelet.unplug()` does not: the cluster has to find out by itself, as when the power goes out.

The channel carries `Uint8Array` messages of at most 64 KiB and must keep them all and in order. This is the one for WebRTC:

```js
/** One end of a data channel as a port. Ordered and reliable, which is the default of createDataChannel. */
function portOf(channel) {
  const { port1, port2 } = new MessageChannel();
  const waiting = [];
  const flush = () => { while (waiting.length > 0 && channel.readyState === 'open' && channel.bufferedAmount < 1 << 20) channel.send(waiting.shift()); };
  channel.binaryType = 'arraybuffer';
  channel.bufferedAmountLowThreshold = 1 << 19;
  channel.onopen = channel.onbufferedamountlow = flush;
  channel.onmessage = ({ data }) => port1.postMessage(new Uint8Array(data), [data]);
  port1.onmessage = ({ data }) => { waiting.push(data); flush(); };
  return port2;
}
```

Call `cluster.remove(name)` as soon as the page knows that the other side is gone. Without it the cluster waits for the grace period below.

## Which pods go there

None, until a manifest asks. A device that joins has the taint `cluster.browser/guest:NoSchedule`, so a pod needs a toleration for it, and a
reason to prefer it:

```yaml
spec:
  affinity:
    nodeAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          preference:
            matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [phone]}]
  tolerations:
    - {key: cluster.browser/guest, operator: Exists, effect: NoSchedule}
    - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 2}
```

With a preference the pod runs here again when the device is gone. With `nodeSelector` instead, it waits until the device is back. Without either,
it stays here: the scheduler takes the local node when two are equally good. A pod with a volume never leaves, because its disk is here.

A phone can start a cluster that it could not hold alone. It keeps the broker, the database and the control plane, and every other service of a
payment has a `nodeSelector` for a device that joins later (`test/browser/apart.test.ts`). Until then those pods are `Pending`. In Chromium on
Linux, after 60 payments, the process of the page used 420 MB this way, and 630 MB with every service in it.

## When it disappears

The rules are the ones of Kubernetes:

| What happens | What the cluster does |
|---|---|
| The device says goodbye, or the page calls `remove` | the node is deleted, and its pods with it, at once |
| Nothing is heard for `NODE_MONITOR_GRACE_PERIOD` | the node is `NotReady`, its pods leave the endpoints, and it gets the taint `node.kubernetes.io/unreachable` |
| The node is still silent when the toleration of a pod ends | the pod is deleted |
| The node answers again before that | it is `Ready`, and its pods were never touched |

The replica set puts a *new* pod in the place of a deleted one. It is a pod that never failed, so there is no `CrashLoopBackOff` to wait for:
what remains is the time to start the program.

The defaults are the ones of Kubernetes too, 50 seconds and then 5 minutes. They suit a data center, where a silent machine often comes back. For a
phone they are far too long, so a page sets its own, and says so:

```js
Cluster.start({ baseUrl, manifests, controlPlane: { env: { NODE_MONITOR_GRACE_PERIOD: '3s', DEFAULT_UNREACHABLE_TOLERATION: '2s' } } });
```

A device says that it is alive once a second, so a grace period under 3 seconds takes a slow second for a death.

Nothing that was in the hands of a dead pod is lost, and nothing is done twice. The broker gives a message to another consumer when it was not
confirmed in 10 seconds, so the payments that the pod had already taken finish that much later than the others.
`test/browser/failover.test.ts` ends a browser in the middle of a stream of payments and counts them.

## Trust

The two devices do not have to trust each other more than this:

- **The cluster** treats every message as hostile. Messages have a size, a rate and a shape, and the first one that breaks a rule ends the node. A pod
  there opens connections only to the targets in the annotation `cluster.browser/egress` of its manifest (`nats:4222 telemetry:4318`), and to
  nothing without one. No other program of the cluster can be reached, and the control plane API never.
- **The device** runs only images that its own page named, from its own origin, and only when they are the same build as the ones of the cluster. It
  refuses volumes, anything above the memory that it offered and a ninth pod, and leaves when the cluster breaks a rule, such as starting the same pod twice.

One thing remains, and no check can take it away: **whoever runs a service can lie in its name.** A hostile device with the fraud model can approve
everything. The broker has no authorization, so a pod that may reach it can also publish on the subjects of the others. Invite the devices of
people whom you would let run that service.

## Limits

- A device in the background may stop at any moment, and a phone with its screen off soon will. To the cluster it looks dead, and is treated so.
- Connections between the devices share one channel. A lost packet holds all of them back.
- The memory that a device offers is a promise. What is enforced there is what is enforced here: the limit of each WebAssembly memory.
- Nodes are not saved. After a reload the cluster has one node again, and pods that only select another one wait for it.
