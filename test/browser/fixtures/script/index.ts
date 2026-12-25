// A JavaScript image that does one thing per argument.

import { serve } from '../../../../runtime/src/http.ts';
import type { JsPodMain } from '../../../../runtime/src/types.ts';

export const run: JsPodMain = async (ctx) => {
  switch (ctx.pod.args[0]) {
    case 'end':
      return;
    case 'fail':
      throw new Error('failed on purpose');
    case 'fail-later':
      setTimeout(() => {
        throw new Error('nobody catches this');
      }, 10);
      break;
    case 'big-asset': {
      try {
        ctx.asset('big.bin');
      } catch (err) {
        console.log(err instanceof Error ? err.message : err);
      }
      const words = new Uint32Array(await (await ctx.fetchAsset('big.bin')).arrayBuffer());
      console.log(`${words.byteLength} bytes, ${words.every((w, i) => w === i) ? 'intact' : 'mixed up'}`);
      return;
    }
    case 'long-line':
      ctx.log('0123456789'.repeat(4096));
      return;
    case 'hog': {
      const memory = new WebAssembly.Memory({ initial: 16 });
      for (;;) {
        memory.grow(16);
        console.log(`grew to ${memory.buffer.byteLength >> 20} MiB`);
      }
    }
    case 'stop': {
      // Reading the signal is what says that this image stops by itself.
      const { stopping } = ctx;
      console.log('waiting');
      await new Promise((resolve) => stopping.addEventListener('abort', resolve));
      console.log(`finishing: ${stopping.reason}`);
      return;
    }
    case 'serve':
      serve(ctx.net, 8080, async (req) => {
        if (req.url.pathname === '/throw') throw new Error('on purpose');
        if (req.url.pathname === '/echo') return new Response(req.body);
        if (req.url.pathname === '/asset') return new Response((await fetch(ctx.asset('files/asset.txt'))).body);
        const answer = {
          method: req.method,
          query: req.url.searchParams.get('name'),
          body: await req.text(),
          from: req.from,
          greeting: ctx.pod.env['GREETING'],
        };
        return Response.json(answer, { headers: { 'x-served-by': ctx.pod.name } });
      });
      ctx.log('listening');
      break;
  }
  await new Promise(() => {});
};
