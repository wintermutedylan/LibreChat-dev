import { Transform } from 'node:stream';
import { fetch as undiciFetch } from 'undici';
import type { TMessageTimings } from 'librechat-data-provider';
import type { OpenAIConfiguration } from '~/types';

type FetchFn = NonNullable<NonNullable<OpenAIConfiguration>['fetch']>;
type FetchReturn = Awaited<ReturnType<FetchFn>>;

function isPositiveFinite(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0;
}

/**
 * Extracts inference speed metrics from a llama-server SSE chunk or completion payload.
 */
export function extractTimings(payload: unknown): TMessageTimings | undefined {
  if (payload == null || typeof payload !== 'object') {
    return undefined;
  }

  const raw = (payload as { timings?: unknown }).timings;
  if (raw == null || typeof raw !== 'object') {
    return undefined;
  }

  const { predicted_per_second, prompt_per_second } = raw as {
    predicted_per_second?: unknown;
    prompt_per_second?: unknown;
  };

  const timings: TMessageTimings = {};
  if (isPositiveFinite(predicted_per_second)) {
    timings.predicted_per_second = predicted_per_second;
  }
  if (isPositiveFinite(prompt_per_second)) {
    timings.prompt_per_second = prompt_per_second;
  }

  return timings.predicted_per_second != null || timings.prompt_per_second != null
    ? timings
    : undefined;
}

function createTimingsLineScanner(onTimings: (timings: TMessageTimings) => void) {
  const decoder = new TextDecoder();
  let buffer = '';

  const processLine = (rawLine: string): void => {
    if (!rawLine.includes('"timings"')) {
      return;
    }
    const trimmed = rawLine.trim();
    if (!trimmed.startsWith('data:')) {
      return;
    }
    const data = trimmed.slice(5).trim();
    if (!data || data === '[DONE]') {
      return;
    }
    try {
      const timings = extractTimings(JSON.parse(data));
      if (timings) {
        onTimings(timings);
      }
    } catch {
      // Ignore partial or non-JSON SSE lines.
    }
  };

  return {
    push(chunk: Uint8Array | string): void {
      const text = typeof chunk === 'string' ? chunk : decoder.decode(chunk, { stream: true });
      buffer += text;
      const lines = buffer.split('\n');
      buffer = lines.pop() ?? '';
      for (const line of lines) {
        processLine(line);
      }
    },
    flush(): void {
      buffer += decoder.decode();
      if (buffer) {
        processLine(buffer);
        buffer = '';
      }
    },
  };
}

function copyHeaders(source: FetchReturn['headers']): Headers {
  const headers = new Headers();
  source.forEach((value, key) => {
    headers.append(key, value);
  });
  return headers;
}

async function tapTimingsResponse(
  response: FetchReturn,
  onTimings: (timings: TMessageTimings) => void,
): Promise<FetchReturn> {
  if (!response.ok) {
    return response;
  }

  const contentType = response.headers.get('content-type')?.toLowerCase() ?? '';
  if (contentType.includes('text/event-stream') && response.body != null) {
    const body = response.body as unknown;
    const scanner = createTimingsLineScanner(onTimings);

    if (typeof (body as ReadableStream<Uint8Array>).pipeThrough === 'function') {
      const tap = new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          scanner.push(chunk);
          controller.enqueue(chunk);
        },
        flush() {
          scanner.flush();
        },
      });
      const tappedBody = (body as ReadableStream<Uint8Array>).pipeThrough(tap);
      return new Response(tappedBody, {
        status: response.status,
        statusText: response.statusText,
        headers: copyHeaders(response.headers),
      }) as unknown as FetchReturn;
    }

    if (typeof (body as NodeJS.ReadableStream).pipe === 'function') {
      const tap = new Transform({
        transform(chunk, _encoding, callback) {
          if (typeof chunk === 'string' || chunk instanceof Uint8Array) {
            scanner.push(chunk);
          }
          callback(null, chunk);
        },
        flush(callback) {
          scanner.flush();
          callback();
        },
      });
      const tappedBody = (body as NodeJS.ReadableStream).pipe(tap);
      return new Proxy(response, {
        get(target, prop, receiver) {
          if (prop === 'body') {
            return tappedBody;
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
    }

    return response;
  }

  if (contentType.includes('application/json')) {
    const text = await response.text();
    if (text.includes('"timings"')) {
      try {
        const timings = extractTimings(JSON.parse(text));
        if (timings) {
          onTimings(timings);
        }
      } catch {
        // Ignore malformed JSON payloads and preserve original body for SDK error handling.
      }
    }
    return new Response(text, {
      status: response.status,
      statusText: response.statusText,
      headers: copyHeaders(response.headers),
    }) as unknown as FetchReturn;
  }

  return response;
}

/**
 * Wraps an OpenAI SDK fetch function to capture llama-server `timings` without altering stream chunks.
 */
export function createTimingsFetch(
  baseFetch: FetchFn | undefined,
  onTimings: (timings: TMessageTimings) => void,
): FetchFn {
  const runFetch = baseFetch ?? (undiciFetch as unknown as FetchFn);
  return (async (input, init) => {
    const response = await runFetch(input, init);
    return tapTimingsResponse(response, onTimings);
  }) as FetchFn;
}

/**
 * Returns a shallow copy of an OpenAI SDK `configuration` whose `fetch` observes llama-server `timings`.
 */
export function wrapOpenAIConfigurationWithTimings(
  configuration: OpenAIConfiguration | undefined,
  onTimings: (timings: TMessageTimings) => void,
): OpenAIConfiguration {
  return {
    ...configuration,
    fetch: createTimingsFetch(configuration?.fetch, onTimings),
  };
}
