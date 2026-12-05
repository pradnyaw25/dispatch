/** Test helper: read SSE frames from a Response or ReadableStream one at a time. */
export interface Frame {
  event: string;
  data: unknown;
  /** Raw comment text for heartbeat frames (`: ping`). */
  comment?: string;
}

export class FrameReader {
  private readonly reader: ReadableStreamDefaultReader<Uint8Array>;
  private readonly decoder = new TextDecoder();
  private buffer = "";
  private readonly queue: Frame[] = [];
  done = false;

  constructor(source: Response | ReadableStream<Uint8Array>) {
    const stream = (source instanceof Response ? source.body! : source) as ReadableStream<Uint8Array>;
    this.reader = stream.getReader() as ReadableStreamDefaultReader<Uint8Array>;
  }

  /** Next frame, or undefined once the stream ends. */
  async next(): Promise<Frame | undefined> {
    while (this.queue.length === 0) {
      if (this.done) return undefined;
      const { value, done } = await this.reader.read();
      if (done) {
        this.done = true;
        return this.queue.shift();
      }
      this.buffer += this.decoder.decode(value, { stream: true });
      let idx: number;
      while ((idx = this.buffer.indexOf("\n\n")) !== -1) {
        const raw = this.buffer.slice(0, idx);
        this.buffer = this.buffer.slice(idx + 2);
        this.queue.push(parseFrame(raw));
      }
    }
    return this.queue.shift();
  }

  /** Read frames until one satisfies `pred`, returning it; throws if the stream ends first. */
  async until(pred: (f: Frame) => boolean): Promise<Frame> {
    for (;;) {
      const f = await this.next();
      if (!f) throw new Error("stream ended before a matching frame arrived");
      if (pred(f)) return f;
    }
  }

  cancel(): Promise<void> {
    return this.reader.cancel();
  }
}

export function parseFrame(raw: string): Frame {
  let event = "message";
  const data: string[] = [];
  const comments: string[] = [];
  for (const line of raw.split("\n")) {
    if (line.startsWith(":")) comments.push(line.slice(1).trim());
    else if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("data:")) data.push(line.slice(5).trim());
  }
  if (data.length === 0 && comments.length > 0) {
    return { event: "comment", data: undefined, comment: comments.join("\n") };
  }
  return { event, data: data.length ? JSON.parse(data.join("\n")) : undefined };
}
