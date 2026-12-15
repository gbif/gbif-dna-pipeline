/**
 * Port of org.gbif.dna.core.hbase.ModulusSalt: row key `<salt>:<key>` with
 * salt = (key.hashCode() & 0xfffffff) % modulus, zero padded to the digits of modulus - 1.
 */
export const SEPARATOR = ':';

export class ModulusSalt {
  readonly modulus: number;
  private readonly digits: number;

  constructor(modulus: number) {
    if (!Number.isInteger(modulus) || modulus <= 0) {
      throw new RangeError('Modulus must be an integer greater than 0');
    }
    this.modulus = modulus;
    this.digits = Math.max(1, String(modulus - 1).length);
  }

  saltOf(key: string): number {
    return (javaHashCode(key) & 0xfffffff) % this.modulus;
  }

  /** The row key as a string, e.g. `07:3f2a...` */
  saltToString(key: string): string {
    return String(this.saltOf(key)).padStart(this.digits, '0') + SEPARATOR + key;
  }
}

/** java.lang.String#hashCode: s[0]*31^(n-1) + ... + s[n-1] over UTF-16 code units, int32 overflow. */
export function javaHashCode(s: string): number {
  let h = 0;
  for (let i = 0; i < s.length; i++) {
    h = (Math.imul(31, h) + s.charCodeAt(i)) | 0;
  }
  return h;
}
