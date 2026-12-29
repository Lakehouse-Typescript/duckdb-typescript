import { Vector, type DataType } from 'datafusion-typescript';
import { Scalar, type Datum } from 'datafusion-typescript/arrow';
import { DuckDBError } from './errors.js';

// Arithmetic can widen the 39-digit storage type. A fractional decimal keeps its own scale.
export function wideInteger(type: DataType) {
  return type.kind === 'Decimal256' && type.precision > 38 && type.scale === 0;
}

export function checkedInteger(n: bigint, tolerant = false) {
  if (BigInt.asIntN(128, n) === n) return n;
  if (tolerant) return null;
  throw new DuckDBError('EXECUTION', 'Integer exceeds the signed HUGEINT range');
}

// The physical decimal accepts more than 128 signed bits. Keep each valid slot
// intact and only copy the validity bitmap when TRY_CAST encounters overflow.
export function checkRange(vector: Vector, tolerant = false): Vector {
  if (vector.dict) {
    const dict = checkRange(vector.dict, tolerant);
    return dict === vector.dict ? vector : Vector.encoded(vector.type, vector.codes!, dict, vector.validity);
  }
  if (vector.children.length) {
    const children = vector.children.map(child => checkRange(child, tolerant));
    if (children.some((child, i) => child !== vector.children[i]))
      return new Vector(vector.type, vector.length, vector.data, vector.validity, vector.offsets, children);
  }
  if (!wideInteger(vector.type) || vector.data instanceof Float64Array) return vector;
  let validity: Uint8Array | undefined;
  for (let i = 0; i < vector.length; i++) {
    const value = vector.get(i);
    if (typeof value === 'bigint' && checkedInteger(value, tolerant) === null) {
      validity ??= vector.validity ? Uint8Array.from(vector.validity) : new Uint8Array(vector.length).fill(1);
      validity[i] = 0;
    }
  }
  return validity ? vector.withValidity(validity) : vector;
}

export function checkedCast(input: Datum, tolerant: boolean): Datum {
  if (input instanceof Vector) return checkRange(input, tolerant);
  if (wideInteger(input.type)) {
    return typeof input.value === 'bigint' && checkedInteger(input.value, tolerant) === null
      ? Scalar.null(input.type) : input;
  }
  return Scalar.fromVector(checkRange(input.toVector(), tolerant), 0);
}
