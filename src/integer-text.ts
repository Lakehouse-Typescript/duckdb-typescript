export type IntegerKind = 'integer' | 'unsigned' | 'hugeint';

const limits = {
  integer: (1n << 63n) - 1n,
  unsigned: (1n << 64n) - 1n,
  hugeint: (1n << 127n) - 1n,
};

// Normalize a VARCHAR before the Arrow cast checks the destination width.
// DuckDB reads the whole and fractional parts into separate accumulators.
export function integerText(input: string, kind: IntegerKind): string | undefined {
  let text = input.replace(/^[\t-\r ]+/, '');
  if (kind === 'unsigned' && text[0] === '-') return /^-0+$/.test(text) ? '0' : undefined;
  if (/^[+-]?\d{1,39}$/.test(text)) return text;

  const hex = /^0x/i.test(text);
  if (text.includes('_')) {
    const misplaced = hex ? /(?<![\da-f])_|_(?![\da-f])/i : /(?<!\d)_|_(?!\d)/;
    if (misplaced.test(text)) return;
    text = text.replaceAll('_', '');
  }
  if (hex || /^0b/i.test(text)) {
    if (!(hex ? /^0x[\da-f]+$/i : /^0b[01]+$/i).test(text)) return;
    const digits = text.slice(2).replace(/^0+/, '');
    if (digits.length > (hex ? 32 : 128)) return;
    return digits ? String(BigInt(text.slice(0, 2) + digits)) : '0';
  }

  const parts = /^([+-]?)(\d*)(?:\.(\d*))?(?:e([+-]?\d+))?[\t-\r ]*$/i.exec(text);
  if (!parts || (!parts[2] && !parts[3])) return;
  const negative = parts[1] === '-', exponent = Number(parts[4] ?? 0);
  if (exponent < -32768 || exponent > 32767) return;
  const whole = parts[2].replace(/^0+/, '');
  const limit = limits[kind];
  if (whole.length > 39 || (whole.length >= 19 && BigInt(whole) > limit + (negative ? 1n : 0n))) return;

  let fraction = exponent < 0 ? '' : parts[3] ?? '';
  if (fraction.length >= 19) {
    const start = fraction.search(/[1-9]/);
    if (start < 0) fraction = '';
    else {
      const end = start + String(limit).length;
      const fits = BigInt(fraction.slice(start, end)) <= limit;
      if (kind === 'hugeint' && (!fits || fraction.length > end)) return;
      fraction = fraction.slice(0, fits ? end : end - 1);
    }
  }
  // Shift the decimal point first, then round the magnitude away from
  // zero at a tie. Only the retained digits ever enter a bigint or pad.
  const digits = whole + fraction, first = digits.search(/[1-9]/), point = whole.length + exponent;
  if (first < 0 || point < first) return '0';
  if (point - first > 39) return;
  const magnitude = digits.slice(first, point).padEnd(point - first, '0') || '0';
  const rounded = digits[point] >= '5' ? String(BigInt(magnitude) + 1n) : magnitude;
  return negative ? '-' + rounded : rounded;
}
