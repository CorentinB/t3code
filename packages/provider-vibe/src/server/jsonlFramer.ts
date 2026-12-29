export interface OversizedRecord {
  readonly prefix: string;
  readonly recordLength: number;
}

const PREFIX_CHARS = 256;

// Only LF ends a record. Report overflow immediately, even if the writer never sends LF.
export function makeJsonlFramer(maxRecordChars: number) {
  let buffer = "";
  let prefix = "";
  let dropping = false;
  return (chunk: string) => {
    const records: Array<string | OversizedRecord> = [];
    let start = 0;
    while (start < chunk.length) {
      const newline = chunk.indexOf("\n", start);
      const end = newline < 0 ? chunk.length : newline;
      if (!dropping) {
        const recordLength = buffer.length + end - start;
        // Keep routing information without flattening a huge string on overflow.
        if (buffer.length < PREFIX_CHARS && (newline < 0 || recordLength > maxRecordChars)) {
          prefix = buffer + chunk.slice(start, Math.min(end, start + PREFIX_CHARS - buffer.length));
        }
        if (recordLength > maxRecordChars) {
          records.push({ prefix, recordLength });
          buffer = "";
          prefix = "";
          dropping = true;
        } else {
          buffer += chunk.slice(start, end);
        }
      }
      if (newline < 0) break;
      if (buffer.length > 0) {
        records.push(buffer.endsWith("\r") ? buffer.slice(0, -1) : buffer);
      }
      buffer = "";
      prefix = "";
      dropping = false;
      start = newline + 1;
    }
    return records;
  };
}
