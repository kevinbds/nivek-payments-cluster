// Turns Arrow record batches into the rows of a JSON answer. The rules are in
// docs/contracts.md: a value is never rounded, so an integer that a number
// cannot hold and a decimal with a fraction come as text.

import { DataType, type Data, type Field, type RecordBatch, type Schema, type Vector } from 'apache-arrow';

export interface ResultColumn {
  name: string;
  /** Type in SQL. */
  type: string;
}

/** A value that the engine cannot hand over, so the query has to cast it. */
export class UnsupportedType extends Error {
  constructor(column: string, type: string) {
    super(`column ${column}: ${type} has no form in a result, cast it to VARCHAR`);
    this.name = 'UnsupportedType';
  }
}

export function resultColumns(schema: Schema): ResultColumn[] {
  return schema.fields.map((f) => ({ name: f.name, type: sqlName(f, f.name) }));
}

type Read = (row: number) => unknown;

/** Appends the first `count` rows of a batch. */
export function appendRows(rows: unknown[][], columns: Vector[], count: number): void {
  const readers = columns.map(reader);
  for (let i = 0; i < count; i++) rows.push(readers.map((read) => read(i)));
}

/** How many rows from the start of a batch fit in some bytes. */
export function rowsWithin(batch: RecordBatch, bytes: number): number {
  for (let i = 0; i < batch.numRows; i++) {
    for (const column of batch.data.children) bytes -= sizeOf(column, i, i + 1);
    if (bytes < 0) return i;
  }
  return batch.numRows;
}

/** The bytes of the values from one row of a column to another, exclusive. */
function sizeOf({ type, valueOffsets: at, values, children, length }: Data, from: number, to: number): number {
  // Texts and lists of any length say where each row starts. The other types take the same for every row.
  if (at) [from, to] = [at[from] ?? 0, at[to] ?? 0];
  else if (DataType.isFixedSizeList(type)) [from, to] = [from * type.listSize, to * type.listSize];
  if (children.length > 0) return children.reduce((sum, child) => sum + sizeOf(child, from, to), 0);
  return values && length > 0 ? (to - from) * (at ? 1 : values.byteLength / length) : 0;
}

const UNITS = [1n, 1_000n, 1_000_000n, 1_000_000_000n];
const DAY_S = 86_400n;

function sqlName(field: Field, column: string): string {
  const { type } = field;
  if (DataType.isInt(type)) return `${type.isSigned ? '' : 'U'}${{ 8: 'TINYINT', 16: 'SMALLINT', 32: 'INTEGER', 64: 'BIGINT' }[type.bitWidth]}`;
  if (DataType.isFloat(type)) return type.precision === 2 ? 'DOUBLE' : 'FLOAT';
  if (DataType.isDecimal(type)) return `DECIMAL(${type.precision},${type.scale})`;
  if (DataType.isUtf8(type)) return 'VARCHAR';
  if (DataType.isBool(type)) return 'BOOLEAN';
  if (DataType.isDate(type)) return 'DATE';
  if (DataType.isTime(type)) return 'TIME';
  if (DataType.isTimestamp(type)) return type.timezone ? 'TIMESTAMP WITH TIME ZONE' : 'TIMESTAMP';
  if (DataType.isInterval(type)) return 'INTERVAL';
  if (DataType.isBinary(type)) return 'BLOB';
  if (DataType.isNull(type)) return 'NULL';
  if (DataType.isList(type)) return `${sqlName(type.children[0] as Field, column)}[]`;
  if (DataType.isStruct(type)) return `STRUCT(${type.children.map((f: Field) => `${f.name} ${sqlName(f, column)}`).join(', ')})`;
  if (DataType.isMap(type)) {
    const [key, value] = (type.children[0]?.type.children ?? []) as Field[];
    return `MAP(${key ? sqlName(key, column) : ''}, ${value ? sqlName(value, column) : ''})`;
  }
  throw new UnsupportedType(column, String(type));
}

/** A reader for one column of one batch. */
function reader(v: Vector): Read {
  const { type } = v as { type: DataType };
  const valid = (f: Read): Read => (i) => (v.isValid(i) ? f(i) : null);
  // A batch from the stream has one chunk, and its values start at the first row.
  const values = v.data[0]?.values as unknown;
  if (DataType.isInt(type)) return valid((i) => integer(BigInt(v.get(i) as number | bigint)));
  if (DataType.isFloat(type)) return valid((i) => finite(v.get(i) as number));
  if (DataType.isDecimal(type)) return valid((i) => decimal(values as Uint32Array, i, type.scale));
  if (DataType.isDate(type)) return valid((i) => date((values as Int32Array)[i] ?? 0));
  if (DataType.isTime(type)) return valid((i) => timeOfDay(BigInt((values as BigInt64Array | Int32Array)[i] ?? 0), UNITS[type.unit] ?? 1n));
  if (DataType.isTimestamp(type)) return valid((i) => timestamp((values as BigInt64Array)[i] ?? 0n, UNITS[type.unit] ?? 1n, type.timezone ? 'Z' : ''));
  if (DataType.isInterval(type)) return valid((i) => interval(values as Int32Array, i));
  if (DataType.isBinary(type)) return valid((i) => base64(v.get(i) as Uint8Array));
  if (DataType.isList(type)) return valid(elements(v, reader(v.getChildAt(0) as Vector)));
  if (DataType.isStruct(type)) {
    const names = type.children.map((f: Field) => f.name);
    const children = names.map((_: string, k: number) => reader(v.getChildAt(k) as Vector));
    return valid((i) => Object.fromEntries(names.map((name: string, k: number) => [name, children[k]?.(i)])));
  }
  if (DataType.isMap(type)) {
    const entries = v.getChildAt(0) as Vector;
    const [key, value] = [reader(entries.getChildAt(0) as Vector), reader(entries.getChildAt(1) as Vector)];
    const read = elements(v, (j) => [fieldName(key(j)), value(j)] as const);
    return valid((i) => Object.fromEntries(read(i)));
  }
  return valid((i) => v.get(i) as unknown);
}

/** The elements of a row, which are neighbours in the child of the column. */
function elements<T>(v: Vector, read: (row: number) => T): (row: number) => T[] {
  const at = v.data[0]?.valueOffsets as Int32Array;
  return (i) => {
    const from = at[i] ?? 0;
    return Array.from({ length: (at[i + 1] ?? from) - from }, (_, k) => read(from + k));
  };
}

/** The key of a map as the name of a field. */
const fieldName = (key: unknown): string => (typeof key === 'object' ? JSON.stringify(key) : String(key));

const integer = (n: bigint): number | string => (n >= Number.MIN_SAFE_INTEGER && n <= Number.MAX_SAFE_INTEGER ? Number(n) : String(n));
const finite = (n: number): number | string => (Number.isFinite(n) ? n : String(n));

function decimal(words: Uint32Array, row: number, scale: number): number | string {
  let n = 0n;
  for (let k = 3; k >= 0; k--) n = (n << 32n) | BigInt(words[row * 4 + k] ?? 0);
  n = BigInt.asIntN(128, n);
  if (scale === 0) return integer(n);
  const digits = String(n < 0n ? -n : n).padStart(scale + 1, '0');
  return `${n < 0n ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

/** Digits after the second, without zeros at the end. */
function fraction(rest: bigint, unit: bigint): string {
  if (rest === 0n) return '';
  return '.' + String(rest).padStart(String(unit).length - 1, '0').replace(/0+$/, '');
}

function timestamp(value: bigint, unit: bigint, zone: string): string {
  let seconds = value / unit;
  let rest = value % unit;
  if (rest < 0n) [seconds, rest] = [seconds - 1n, rest + unit];
  const ms = Number(seconds) * 1000;
  // DuckDB has infinite timestamps, and years that a Date does not reach.
  if (Math.abs(ms) > 8.64e15) return value > 0n ? 'infinity' : '-infinity';
  return new Date(ms).toISOString().slice(0, -'.000Z'.length) + fraction(rest, unit) + zone;
}

function date(days: number): string {
  const text = timestamp(BigInt(days) * DAY_S, 1n, '').split('T')[0] ?? '';
  // A year of more than four digits comes with a sign and zeros in front.
  return text.replace(/^\+0*/, '');
}

function timeOfDay(value: bigint, unit: bigint): string {
  return new Date(Number(value / unit) * 1000).toISOString().slice(11, 19) + fraction(value % unit, unit);
}

/** ISO 8601, for example P1M2DT3.5S. */
function interval(words: Int32Array, row: number): string {
  // From the buffer: apache-arrow counts 3 words for a row, not 4, so in a batch that was cut `words` ends too early.
  const [months = 0, days = 0] = new Int32Array(words.buffer, words.byteOffset + row * 16, 2);
  const ns = new BigInt64Array(words.buffer, words.byteOffset + row * 16 + 8, 1)[0] ?? 0n;
  const abs = ns < 0n ? -ns : ns;
  const seconds = `${ns < 0n ? '-' : ''}${abs / 1_000_000_000n}${fraction(abs % 1_000_000_000n, 1_000_000_000n)}`;
  return `P${months ? `${months}M` : ''}${days ? `${days}D` : ''}${ns !== 0n || (!months && !days) ? `T${seconds}S` : ''}`;
}

function base64(bytes: Uint8Array): string {
  let text = '';
  for (const b of bytes) text += String.fromCharCode(b);
  return btoa(text);
}
