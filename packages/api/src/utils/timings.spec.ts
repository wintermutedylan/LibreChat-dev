import { Readable } from 'node:stream';
import type { TMessageTimings } from 'librechat-data-provider';
import { extractTimings, createTimingsFetch, wrapOpenAIConfigurationWithTimings } from './timings';

describe('timings utilities', () => {
  describe('extractTimings', () => {
    it('extracts predicted_per_second and prompt_per_second from llama-server payloads', () => {
      expect(
        extractTimings({
          choices: [],
          timings: {
            predicted_per_second: 54.32,
            prompt_per_second: 312.8,
            predicted_n: 120,
          },
        }),
      ).toEqual({
        predicted_per_second: 54.32,
        prompt_per_second: 312.8,
      });
    });

    it('ignores missing, non-positive, or non-finite values', () => {
      expect(extractTimings({})).toBeUndefined();
      expect(extractTimings({ timings: null })).toBeUndefined();
      expect(
        extractTimings({
          timings: { predicted_per_second: 0, prompt_per_second: Number.NaN },
        }),
      ).toBeUndefined();
      expect(
        extractTimings({
          timings: { predicted_per_second: 42.5, prompt_per_second: -1 },
        }),
      ).toEqual({ predicted_per_second: 42.5 });
    });
  });

  describe('createTimingsFetch', () => {
    it('captures timings across split SSE chunks while passing stream bytes through unchanged', async () => {
      const encoder = new TextEncoder();
      const chunks = [
        'data: {"choices":[{"delta":{"content":"Hel"}}]}\n\n',
        'data: {"choices":[{"delta":{"content":"lo"}}],"tim',
        'ings":{"predicted_per_second":68.45,"prompt_per_second":420.1}}\n\ndata: [DONE]\n\n',
      ];
      const baseFetch = jest.fn(async () => {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            for (const chunk of chunks) {
              controller.enqueue(encoder.encode(chunk));
            }
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { 'content-type': 'text/event-stream' },
        });
      });

      const captured: TMessageTimings[] = [];
      const wrappedFetch = createTimingsFetch(baseFetch as never, (timings) => {
        captured.push(timings);
      });

      const response = await wrappedFetch('http://localhost:8080/v1/chat/completions');
      const bodyText = await response.text();

      expect(bodyText).toBe(chunks.join(''));
      expect(captured).toEqual([{ predicted_per_second: 68.45, prompt_per_second: 420.1 }]);
    });

    it('does not fire onTimings for non-llama-server SSE streams', async () => {
      const encoder = new TextEncoder();
      const payload = 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\ndata: [DONE]\n\n';
      const baseFetch = jest.fn(async () => {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode(payload));
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { 'content-type': 'text/event-stream' },
        });
      });

      const onTimings = jest.fn();
      const wrappedFetch = createTimingsFetch(baseFetch as never, onTimings);
      const response = await wrappedFetch('http://localhost:8080/v1/chat/completions');

      expect(await response.text()).toBe(payload);
      expect(onTimings).not.toHaveBeenCalled();
    });

    it('captures timings from non-streaming JSON responses and leaves error responses untouched', async () => {
      const jsonBody = JSON.stringify({
        choices: [{ message: { content: 'done' } }],
        timings: { predicted_per_second: 31.7 },
      });
      const baseFetch = jest
        .fn()
        .mockResolvedValueOnce(
          new Response(jsonBody, {
            status: 200,
            headers: { 'content-type': 'application/json' },
          }),
        )
        .mockResolvedValueOnce(
          new Response('upstream error', {
            status: 500,
            headers: { 'content-type': 'text/plain' },
          }),
        );

      const onTimings = jest.fn();
      const wrappedFetch = createTimingsFetch(baseFetch as never, onTimings);

      const okRes = await wrappedFetch('http://localhost:8080/v1/chat/completions');
      expect(await okRes.text()).toBe(jsonBody);
      expect(onTimings).toHaveBeenCalledWith({ predicted_per_second: 31.7 });

      const errRes = await wrappedFetch('http://localhost:8080/v1/chat/completions');
      expect(errRes.status).toBe(500);
      expect(await errRes.text()).toBe('upstream error');
    });

    it('captures timings from Node Readable SSE streams (node-fetch compatibility)', async () => {
      const payload =
        'data: {"choices":[],"timings":{"predicted_per_second":91.2}}\n\ndata: [DONE]\n\n';
      const baseFetch = jest.fn(async () => ({
        ok: true,
        status: 200,
        statusText: 'OK',
        headers: new Headers({ 'content-type': 'text/event-stream' }),
        body: Readable.from([Buffer.from(payload)]),
      }));

      const onTimings = jest.fn();
      const wrappedConfig = wrapOpenAIConfigurationWithTimings(
        { baseURL: 'http://localhost:8080/v1', fetch: baseFetch as never },
        onTimings,
      );

      const response = await wrappedConfig!.fetch!('http://localhost:8080/v1/chat/completions');
      const chunks: Buffer[] = [];
      for await (const chunk of response.body as unknown as AsyncIterable<Buffer>) {
        chunks.push(Buffer.from(chunk));
      }

      expect(Buffer.concat(chunks).toString('utf8')).toBe(payload);
      expect(onTimings).toHaveBeenCalledWith({ predicted_per_second: 91.2 });
    });
  });
});
