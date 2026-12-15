import { createHash } from 'node:crypto';

/**
 * Port of org.gbif.dna.core.SequenceProcessor (gbif-dna-core). It must clean and hash exactly as
 * the Java does, otherwise the nucleotideSequenceID will not match the HBase row; the shared
 * fixture in test/fixtures/java-vectors.json is generated from the Java and checked by the tests.
 */
export interface SequenceProcessorConfig {
  anchorChars: string;
  anchorMinrun: number;
  anchorStrict: string;
  /** A regex (Java syntax in the Java config; the default is valid in both) */
  gapRegex: string;
  naturalLanguageRegex: string;
  iupacRna: string;
  iupacDna: string;
  nrunCapFrom: number;
  nrunCapTo: number;
}

export const DEFAULT_CONFIG: Readonly<SequenceProcessorConfig> = Object.freeze({
  anchorChars: 'ACGTU',
  anchorMinrun: 8,
  anchorStrict: 'ACGTU',
  gapRegex: '[-\\.]',
  naturalLanguageRegex: 'UNMERGED',
  iupacRna: 'ACGTURYSWKMBDHVN',
  iupacDna: 'ACGTRYSWKMBDHVN',
  nrunCapFrom: 6,
  nrunCapTo: 5,
});

/** Cleaning result and quality metrics, as SequenceProcessor.Result. */
export interface ProcessingResult {
  seqId: string | null;
  rawSequence: string;
  /** The cleaned sequence; null when invalid, '' when nothing is left after trimming */
  sequence: string | null;
  sequenceLength: number;
  nonIupacFraction: number | null;
  nonACGTNFraction: number | null;
  nFraction: number | null;
  nRunsCapped: number;
  gcContent: number | null;
  naturalLanguageDetected: boolean;
  endsTrimmed: boolean;
  gapsOrWhitespaceRemoved: boolean;
  /** MD5 (lowercase hex) of the cleaned sequence; null when invalid or empty */
  nucleotideSequenceID: string | null;
  invalid: boolean;
}

// Java's \s without UNICODE_CHARACTER_CLASS; JS \s would also match Unicode spaces.
const JAVA_WS = /[ \t\n\x0B\f\r]/;
const JAVA_WS_RUNS = /[ \t\n\x0B\f\r]+/g;

export class SequenceProcessor {
  private readonly config: SequenceProcessorConfig;
  private readonly naturalLanguage: RegExp;
  private readonly gap: RegExp;
  private readonly gapAll: RegExp;
  private readonly anchorAll: RegExp;
  private readonly nRunAll: RegExp;
  private readonly nonIupacAll: RegExp;
  private readonly nCapTo: string;

  constructor(config: Partial<SequenceProcessorConfig> = {}) {
    this.config = { ...DEFAULT_CONFIG, ...config };
    const c = this.config;
    this.naturalLanguage = new RegExp(c.naturalLanguageRegex);
    this.gap = new RegExp(c.gapRegex);
    this.gapAll = new RegExp(c.gapRegex, 'g');
    this.anchorAll = new RegExp(`[${c.anchorChars}]{${c.anchorMinrun},}`, 'g');
    this.nRunAll = new RegExp(`N{${c.nrunCapFrom},}`, 'g');
    this.nonIupacAll = new RegExp(`[^${c.iupacDna}]`, 'g');
    this.nCapTo = 'N'.repeat(c.nrunCapTo);
  }

  processOneSequence(seq: string | null | undefined, seqId: string | null = null): ProcessingResult {
    const raw = seq ?? '';

    // A: whitespace + upper case
    const rawHasWs = JAVA_WS.test(raw);
    const s1 = raw.replace(JAVA_WS_RUNS, '').toUpperCase();

    // B: natural language
    const naturalLanguageDetected = this.naturalLanguage.test(s1);

    // C: gaps
    const hasGaps = this.gap.test(s1);
    const s2 = s1.replace(this.gapAll, '');
    const gapsOrWhitespaceRemoved = rawHasWs || hasGaps;

    // D: RNA -> DNA, E: ? -> N
    const s4 = s2.replaceAll('U', 'T').replaceAll('?', 'N');

    // F: trim to the first and last anchor run (wipe when there is none)
    const anchors = [...s4.matchAll(this.anchorAll)];
    let s6: string;
    let endsTrimmed: boolean;
    if (s4.length === 0) {
      s6 = '';
      endsTrimmed = false;
    } else if (anchors.length === 0) {
      s6 = '';
      endsTrimmed = true;
    } else {
      // the Java re-matches on the front-trimmed string; anchors are unchanged by the cut
      const first = anchors[0]!;
      const last = anchors[anchors.length - 1]!;
      const start = first.index;
      const end = last.index + last[0].length;
      s6 = s4.substring(start, end);
      endsTrimmed = start > 0 || end < s4.length;
    }

    // G: cap N runs
    const nRunsCapped = count(s6, this.nRunAll);
    const s7 = s6.replace(this.nRunAll, this.nCapTo);

    const sequenceLength = s7.length;
    const fraction = (n: number) => (sequenceLength > 0 ? n / sequenceLength : null);
    const nFraction = fraction(countChar(s7, 'N'));
    const nonACGTNFraction = fraction(count(s7, /[^ACGTN]/g));
    const nonIupacFraction = fraction(count(s7, this.nonIupacAll));

    const gc = count(s7, /[GC]/g);
    const acgt = count(s7, /[ACGT]/g);
    const gcContent = acgt > 0 ? gc / acgt : null;

    const invalid = (nonIupacFraction !== null && nonIupacFraction > 0) || naturalLanguageDetected;

    return {
      seqId,
      rawSequence: raw,
      sequence: invalid ? null : s7,
      sequenceLength,
      nonIupacFraction,
      nonACGTNFraction,
      nFraction,
      nRunsCapped,
      gcContent,
      naturalLanguageDetected,
      endsTrimmed,
      gapsOrWhitespaceRemoved,
      nucleotideSequenceID: invalid ? null : md5(s7),
      invalid,
    };
  }
}

function count(s: string, globalRegex: RegExp): number {
  if (s.length === 0) return 0;
  let n = 0;
  for (const _ of s.matchAll(globalRegex)) n++;
  return n;
}

function countChar(s: string, c: string): number {
  let n = 0;
  for (let i = 0; i < s.length; i++) if (s[i] === c) n++;
  return n;
}

function md5(s: string): string | null {
  return s.length === 0 ? null : createHash('md5').update(s, 'utf8').digest('hex');
}

/** Drops a leading FASTA header line (`>id ...`), so a pasted FASTA record works. */
export function stripFastaHeader(sequence: string | null | undefined): string | null {
  if (sequence == null) return null;
  // String.stripLeading(): drops Character.isWhitespace, i.e. JS \s minus no-break spaces plus \x1C-\x1F
  const s = sequence.replace(/^(?:(?![   ﻿])[\s\x1C-\x1F])+/, '');
  if (s.startsWith('>')) {
    const eol = s.indexOf('\n');
    return eol < 0 ? '' : s.substring(eol + 1);
  }
  return sequence;
}
