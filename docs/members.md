# Several brokers, one stream

The cluster in a tab has one broker and one disk. `member.js` runs a broker that is one of three or more, each in a page of its own and usually
on a device of its own. JetStream keeps a copy of every message on each of them and confirms one only when a majority stored it. Close any page,
and the others go on with everything that was confirmed.

It is the official `nats-server`, in the same `broker.wasm` that the cluster uses. Elections, replication and recovery are its own code.

```js
import { Member } from './member.js';

const members = ['nats-1', 'nats-2', 'nats-3'];
const member = await Member.start({ baseUrl: new URL('.', location.href).href, name: 'nats-1', members, volume: 'nats-1' });

// Once for each other member. The channel is yours.
const link = member.link('nats-2', (bytes) => channel.send(bytes));
channel.onmessage = (e) => link.receive(new Uint8Array(e.data));
channel.onclose = () => link.close();

await member.request('$JS.API.STREAM.CREATE.ORDERS', JSON.stringify({ name: 'ORDERS', subjects: ['orders.>'], num_replicas: 3, storage: 'file',
  retention: 'limits', discard: 'old', allow_direct: true, duplicate_window: 120e9 }));
const reply = await member.request('orders.new', 'hello', { headers: { 'Nats-Msg-Id': '1' } });
```

There is no kernel and no control plane: one worker with the broker, and the page. The types are in `member.d.ts`.

## The channel

The runtime does not know what the channel is. It gives the page messages of up to 64 KiB and expects to find them on the other page whole, in
order and without loss. An ordered WebRTC data channel does that, and so does a WebSocket through a relay.

- A link lives as long as its channel. When a page comes back there is a new channel, so **both** pages make a new link.
- `close` ends every connection over the link, like a cable that is pulled. Call it as soon as the other page is known to be gone. Without it
  the broker finds out by itself in about six seconds.
- `receive` throws and closes the link when the bytes are not what a member sends. The other page can connect to the port for brokers and to
  nothing else.
- Routes have no password: whoever holds a link is a member. Who gets a channel is for the page to decide.

## What an answer means

| A publish ends with | It is |
|---|---|
| a reply with a `seq` and no `error` | stored by a majority. It survives the loss of any minority, disks included |
| status 503 | not stored. There is no leader, because a majority is not here |
| `TimeoutError` | unknown. The leader may have died before or after it stored the message |
| a reply with `error` | read its `err_code`. 10158 means that the same message is still on its way to the majority: not known yet |

When it is not known, send the message again with the same `Nats-Msg-Id`. Inside the `duplicate_window` of the stream it is stored once, and the
reply of the second time has `duplicate: true`.

A page may be alone for longer than that window. For a message that must never be there twice, give each one a subject of its own (`orders.42`) and
add `Nats-Expected-Last-Subject-Sequence: 0`. The second time is then refused with `err_code` 10071, which means that it is stored, however late it
comes.

Like every JetStream with default options, a member confirms before the sync of its disk, which comes at most a quarter of a second later. A
page that closes or a browser that crashes loses nothing. A power cut of a majority within the same quarter of a second can.

A browser may clear the storage of a page. A member that comes back with an empty disk copies everything from the others, and its empty disk does
not count towards a majority: if the only other member there missed the last message, the two wait for the one that has it.

`$JS.API.DIRECT.GET.<stream>` is answered by the member of this page from its own disk, and by nobody when it has no copy. On an ordinary
cluster any member may answer. Here the routes do not carry that subject, so a page can read what it holds itself, also alone, and compare it with
the others.

## How long without a leader

`nats-server` waits 4 to 9 seconds without a leader before it holds an election, which is right for machines in a rack. Pages close all the time
and a person waits, so `cmd/broker/raft.go` changes that to 1.5 to 3 seconds. Those times are private variables of the server. When a new version
moves them, `cmd/broker/raft_test.go` fails and says so, and the broker refuses to start as a member instead of running with other times.

Shorter times are safe for the data: Raft never confirms without a majority, whatever they are. What they risk is an election because of a slow
network, which costs another one.

One thing did hang. A connection between two brokers that is cut on one side only still looks open on the other. The side that lost it dials
again, and the other refuses it as a duplicate of the dead one. If the leader then dies, the two that are left cannot vote for each other, and
neither becomes the leader until the dead connection is found out, which takes the server a minute and a half by default. Members ask every 2 seconds
whether a connection is alive and give it up after two answers that did not come.

`npm run test:members` kills leaders in a row, half of them by silence and not by closing, and cuts connections on one side after each death. It fails when the cluster
takes more than 20 seconds to confirm again, when a confirmed message is missing and when one is there twice.

## Go and `O_SYNC`

The Raft of the server writes its votes with `O_SYNC`, and Go refuses that flag under `js/wasm`. The volumes have `fsync`, so the build compiles
the Go images with a copy of `syscall/fs_js.go` that takes the flag and syncs after each write (`scripts/overlay.mjs`, through
`go build -overlay`). Nothing in the Go installation changes. When a version of Go changes those lines the build stops and shows which one.
