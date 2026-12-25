// ── External Dependencies & Registrations
import { parse as parseStreamRows } from 'supacsv/stream';
import { parse as parseTextRows } from 'supacsv/sync';

// ── DPUse Framework
import { constructIssueCollector, constructTextDecoder, countReplacementCharacters } from '@dpuse/dpuse-shared';
import { getValueDelimiterCharacter, parseDelimitedPreview } from '@dpuse/dpuse-shared';
import type {
    ParsedRecord,
    ParsedRecordsChunk,
    ParsePreviewOptions,
    ParsePreviewResult,
    ParserInterface,
    ParseStreamOptions,
    ParseStreamSummary,
    SampleIssue,
    TextDecoderLike,
    ToolConfig,
    ValueDelimiterId
} from '@dpuse/dpuse-shared';

// ── Types ────────────────────────────────────────────────────────────────────────────────────────────────────────────

type LineEnding = '\n' | '\r' | '\r\n';
type Piece = string | Uint8Array;

// What the pieces handed to supacsv held, counted as they go.
interface PieceCounts {
    byteCount: number;
    lastCharacterCode: number | undefined;
    lineEndingCount: number;
    replacementCharacterCount: number | undefined;
}

// Passes records from supacsv, which reads at its own pace, to the receiver, which asks for a chunk at a time.
interface Handover {
    fail: (error: unknown) => void;
    finish: () => void;
    readonly state: { failure: { error: unknown } | undefined; isFinished: boolean; isStopped: boolean };
    stop: () => void;
    waitForReceiver: () => Promise<void>;
    waitForRecords: () => Promise<void>;
}

// ── Constants ────────────────────────────────────────────────────────────────────────────────────────────────────────

// WebKit hands over a file stream in pieces of about 18 MB, against about 2 MB in Chromium. Each piece is handed to
// supacsv in slices of this size, as the other parser tools parse it, so the tools are compared on the same work.
const MAX_SLICE_BYTE_COUNT = 1_048_576;

const DEFAULT_RECORD_BUFFER_SIZE = 10_000;

const LINE_FEED = 10;
const CARRIAGE_RETURN = 13;

// For telling whether any of four bytes read as one number is under 14, so may be a line ending character: taking 14
// from each byte sets its high bit only when the byte was under 14, or already had the bit set, which is ruled out.
const BYTES_PER_WORD = 4;
const WORD_OF_FIRST_PLAIN_BYTES = 0x0e_0e_0e_0e;
const WORD_OF_HIGH_BITS = 0x80_80_80_80;

// Every value as text, and every record as a list of values, as the other parser tools read them.
const PARSE_OPTIONS = { cast: false, header: false } as const;

// ── Tools ────────────────────────────────────────────────────────────────────────────────────────────────────────────

export class Tool implements ParserInterface {
    private readonly toolConfigs;

    constructor(toolConfigs: ToolConfig[]) {
        this.toolConfigs = toolConfigs;
    }

    /**
     * Parse stream. Reads delimited text from the stream. The caller owns the stream and its fetch, so a failed fetch
     * is the caller's to report. Aborting the signal stops the read and rejects with the signal's reason. supacsv reads
     * every record it meets and reports no problems, so the summary never has issues.
     *
     * UTF-8 is handed to supacsv as bytes, because only bytes go through its WebAssembly scanner, as the Rust parser
     * tool reads UTF-8 as bytes too. supacsv decodes them itself, so the characters it could not read are not counted.
     * Any other encoding is decoded to text first, with the decoder the other parser tools use. supacsv hands over
     * each record through a callback, because waiting for records one at a time costs more than reading them. It is
     * handed its next piece only once a chunk of records that is waiting has been taken, so a slow receiver still
     * holds the read back.
     */
    async *parseStream(stream: ReadableStream<Uint8Array>, options: ParseStreamOptions): AsyncGenerator<ParsedRecordsChunk, ParseStreamSummary, undefined> {
        options.abortSignal.throwIfAborted();
        const recordsPerChunk = Math.max(1, Math.floor(options.chunkSize ?? DEFAULT_RECORD_BUFFER_SIZE));
        const { summariseIssues } = constructIssueCollector();
        const reader = stream.getReader();
        // The stream may not be tied to the signal, so an abort cancels the read rather than waiting for the next
        // piece.
        const cancelRead = (): void => {
            void reader.cancel(options.abortSignal.reason).catch(ignoreCancelFailure);
        };
        options.abortSignal.addEventListener('abort', cancelRead, { once: true });
        let handover: Handover | undefined;

        try {
            const decoder = await constructTextDecoder(options.encodingId, this.toolConfigs);
            const pieceCounts: PieceCounts = { byteCount: 0, lastCharacterCode: undefined, lineEndingCount: 0, replacementCharacterCount: undefined };
            const pieces = decoder.encoding === 'utf-8' ? readBytes(reader, pieceCounts, options.abortSignal) : readText(reader, decoder, pieceCounts, options.abortSignal);
            const { lineEnding, readPieces } = await determineLineEnding(pieces);
            const records: ParsedRecord[] = [];
            let firstValueCount: number | undefined;
            let nonUniformRecordCount = 0;
            let recordCount = 0;
            const addRecord = (values: ParsedRecord): void => {
                if (firstValueCount === undefined) firstValueCount = values.length;
                else if (values.length !== firstValueCount) nonUniformRecordCount++;
                for (let index = 0; index < values.length; index++) if (values[index] === '') values[index] = null;
                records.push(values);
                recordCount++;
            };
            handover = constructHandover();
            const parseOptions = { ...PARSE_OPTIONS, delimiter: getValueDelimiterCharacter(options.valueDelimiterId), newline: lineEnding };
            const heldPieces = holdPieces(readPieces, handover, () => records.length >= recordsPerChunk);
            void parseStreamRows<ParsedRecord>(heldPieces, parseOptions, addRecord).then(handover.finish).catch(handover.fail);
            while (!handover.state.isFinished) {
                await handover.waitForRecords();
                if (handover.state.failure !== undefined) throw handover.state.failure.error;
                yield* takeChunks(records, recordsPerChunk, options.abortSignal, handover.state.isFinished);
            }
            options.abortSignal.throwIfAborted();

            const hasText = pieceCounts.lastCharacterCode !== undefined;
            const isLineEndingLast = pieceCounts.lastCharacterCode === LINE_FEED || pieceCounts.lastCharacterCode === CARRIAGE_RETURN;
            return {
                byteCount: pieceCounts.byteCount,
                commentLineCount: 0,
                emptyLineCount: isLineEndingLast ? 1 : 0,
                lineCount: hasText ? pieceCounts.lineEndingCount + 1 : 0,
                nonUniformRecordCount,
                recordCount,
                ...summariseIssues(),
                replacementCharacterCount: pieceCounts.replacementCharacterCount
            };
        } finally {
            handover?.stop();
            options.abortSignal.removeEventListener('abort', cancelRead);
            void reader.cancel().catch(ignoreCancelFailure); // Releases the item when the receiver stops before the end. A stream already read through ignores it.
        }
    }

    /**
     * Parse preview. Reads the text decoded from the preview's bytes with the decoder 'parseStream' uses. 'isComplete'
     * says whether the preview is the whole file rather than its start, so its last record is read rather than left
     * out as one the preview may have cut off.
     */
    async parsePreview(bytes: Uint8Array, options: ParsePreviewOptions): Promise<ParsePreviewResult> {
        // The choice of delimiter is shared, so every parser makes it the same way.
        const decoder = await constructTextDecoder(options.encodingId, this.toolConfigs);
        return await parseDelimitedPreview(bytes, options, decoder, ({ text }, delimiter, isComplete) => Promise.resolve(parseTextWithDelimiter(text, delimiter, isComplete)));
    }
}

// ── Helpers ──────────────────────────────────────────────────────────────────────────────────────────────────────────

// Hands the stream's bytes to supacsv a slice at a time, counting the line endings in them. A line ending is a line
// feed, or a carriage return not followed by one, so '\r\n' counts once. A slice is a view, not a copy.
async function* readBytes(reader: ReadableStreamDefaultReader<Uint8Array>, pieceCounts: PieceCounts, abortSignal: AbortSignal): AsyncGenerator<Uint8Array> {
    let result = await reader.read();
    while (!result.done) {
        pieceCounts.byteCount += result.value.length;
        for (let sliceStart = 0; sliceStart < result.value.length; sliceStart += MAX_SLICE_BYTE_COUNT) {
            abortSignal.throwIfAborted();
            const slice = result.value.subarray(sliceStart, sliceStart + MAX_SLICE_BYTE_COUNT);
            pieceCounts.lineEndingCount += countLineEndingBytes(slice, pieceCounts.lastCharacterCode);
            pieceCounts.lastCharacterCode = slice.at(-1) ?? pieceCounts.lastCharacterCode;
            yield slice;
        }
        result = await reader.read();
    }
}

// Decodes the stream's bytes a slice at a time and hands supacsv the text, counting its line endings and the characters
// decoding put in place of bytes the encoding cannot read.
async function* readText(reader: ReadableStreamDefaultReader<Uint8Array>, decoder: TextDecoderLike, pieceCounts: PieceCounts, abortSignal: AbortSignal): AsyncGenerator<string> {
    pieceCounts.replacementCharacterCount = 0;
    const countText = (text: string): void => {
        pieceCounts.lineEndingCount += countLineEndingText(text, pieceCounts.lastCharacterCode);
        pieceCounts.lastCharacterCode = text.codePointAt(text.length - 1) ?? pieceCounts.lastCharacterCode;
        pieceCounts.replacementCharacterCount = (pieceCounts.replacementCharacterCount ?? 0) + countReplacementCharacters(text);
    };
    let result = await reader.read();
    while (!result.done) {
        pieceCounts.byteCount += result.value.length;
        for (let sliceStart = 0; sliceStart < result.value.length; sliceStart += MAX_SLICE_BYTE_COUNT) {
            abortSignal.throwIfAborted();
            const text = decoder.decode(result.value.subarray(sliceStart, sliceStart + MAX_SLICE_BYTE_COUNT), { stream: true });
            if (text.length === 0) continue;
            countText(text);
            yield text;
        }
        result = await reader.read();
    }
    const finalText = decoder.decode();
    if (finalText.length === 0) return;
    countText(finalText);
    yield finalText;
}

// Reads pieces until the first line ending can be told, and hands back every piece, those read included. supacsv is
// given the line ending, because without it supacsv holds the text back until it has 4 KB to detect it from, so a
// short stream that has not ended yet gives no records. A '\r' that ends a piece is told apart from '\r\n' by the next
// piece. Text with no line ending is read as one line, whichever is used.
async function determineLineEnding(pieces: AsyncGenerator<Piece>): Promise<{ lineEnding: LineEnding; readPieces: AsyncGenerator<Piece> }> {
    const readPieceList: Piece[] = [];
    let lineEnding: LineEnding | undefined;
    let isCarriageReturnLast = false;
    while (lineEnding === undefined) {
        const result = await pieces.next();
        if (result.done === true) {
            lineEnding = isCarriageReturnLast ? '\r' : '\n';
            break;
        }
        readPieceList.push(result.value);
        if (isCarriageReturnLast) {
            lineEnding = codeAt(result.value, 0) === LINE_FEED ? '\r\n' : '\r';
            break;
        }
        const lineFeedIndex = indexOfCode(result.value, LINE_FEED);
        const carriageReturnIndex = indexOfCode(result.value, CARRIAGE_RETURN);
        if (carriageReturnIndex === -1 && lineFeedIndex === -1) continue;
        if (carriageReturnIndex === -1 || (lineFeedIndex !== -1 && lineFeedIndex < carriageReturnIndex)) lineEnding = '\n';
        else if (carriageReturnIndex === result.value.length - 1) isCarriageReturnLast = true;
        else lineEnding = codeAt(result.value, carriageReturnIndex + 1) === LINE_FEED ? '\r\n' : '\r';
    }
    async function* readPieces(): AsyncGenerator<Piece> {
        yield* readPieceList;
        yield* pieces;
    }
    return { lineEnding, readPieces: readPieces() };
}

// Hands supacsv each piece when it asks for the next one, which it does once it has read every record in the piece
// before. With a chunk of records waiting, the next piece is held until the receiver has taken them.
async function* holdPieces(pieces: AsyncGenerator<Piece>, handover: Handover, hasChunk: () => boolean): AsyncGenerator<Piece> {
    for await (const piece of pieces) {
        yield piece;
        if (hasChunk()) await handover.waitForReceiver();
        if (handover.state.isStopped) return;
    }
}

// supacsv hands over records through a callback, which cannot wait, so the read and the receiver take turns: the read
// stops before its next piece while the receiver takes the records, and the receiver waits while the read goes on.
function constructHandover(): Handover {
    const state: Handover['state'] = { failure: undefined, isFinished: false, isStopped: false };
    let notifyReceiver: (() => void) | undefined;
    let releaseRead: (() => void) | undefined;
    const settle = (): void => {
        state.isFinished = true;
        notifyReceiver?.();
    };
    return {
        state,
        fail: (error: unknown): void => {
            state.failure = { error };
            settle();
        },
        finish: settle,
        stop: (): void => {
            state.isStopped = true;
            releaseRead?.();
        },
        waitForReceiver: (): Promise<void> =>
            new Promise((resolve) => {
                releaseRead = resolve;
                notifyReceiver?.();
            }),
        waitForRecords: (): Promise<void> =>
            new Promise((resolve) => {
                notifyReceiver = resolve;
                releaseRead?.();
            })
    };
}

function codeAt(piece: Piece, index: number): number | undefined {
    return typeof piece === 'string' ? piece.codePointAt(index) : piece[index];
}

function indexOfCode(piece: Piece, code: number): number {
    return typeof piece === 'string' ? piece.indexOf(String.fromCodePoint(code)) : piece.indexOf(code);
}

// Counts four bytes at a time, because a pass over every byte took as long as supacsv takes to read the records. Text
// has few bytes under 14, the tab and the two line ending characters, so most groups of four are passed over on one
// test and only a group holding such a byte is read a byte at a time. A carriage return at the end of the slice before
// is counted there, so a line feed that starts this slice after it is not counted again.
function countLineEndingBytes(bytes: Uint8Array, previousCharacterCode: number | undefined): number {
    const countBytes = (start: number, end: number): number => {
        let count = 0;
        for (let index = start; index < end; index++) {
            const byte = bytes[index];
            const isLineFeedAlone = byte === LINE_FEED && (index === 0 ? previousCharacterCode : bytes[index - 1]) !== CARRIAGE_RETURN;
            if (byte === CARRIAGE_RETURN || isLineFeedAlone) count++;
        }
        return count;
    };
    // A group of four is read as one number, which must start at a multiple of four bytes in the buffer.
    const wordStart = (BYTES_PER_WORD - (bytes.byteOffset % BYTES_PER_WORD)) % BYTES_PER_WORD;
    const wordCount = Math.floor((bytes.length - wordStart) / BYTES_PER_WORD);
    if (wordCount <= 0) return countBytes(0, bytes.length);
    const words = new Uint32Array(bytes.buffer, bytes.byteOffset + wordStart, wordCount);
    let count = countBytes(0, wordStart);
    for (let wordIndex = 0; wordIndex < wordCount; wordIndex++) {
        const word = words[wordIndex] ?? 0;
        if (((word - WORD_OF_FIRST_PLAIN_BYTES) & ~word & WORD_OF_HIGH_BITS) === 0) continue;
        const start = wordStart + wordIndex * BYTES_PER_WORD;
        count += countBytes(start, start + BYTES_PER_WORD);
    }
    return count + countBytes(wordStart + wordCount * BYTES_PER_WORD, bytes.length);
}

function countLineEndingText(text: string, previousCharacterCode: number | undefined): number {
    let count = 0;
    for (let index = text.indexOf('\n'); index !== -1; index = text.indexOf('\n', index + 1)) {
        const characterBefore = index === 0 ? previousCharacterCode : text.codePointAt(index - 1);
        if (characterBefore !== CARRIAGE_RETURN) count++;
    }
    for (let index = text.indexOf('\r'); index !== -1; index = text.indexOf('\r', index + 1)) count++;
    return count;
}

// A stream that has already failed fails again when it is cancelled, and a stream can fail to cancel. Either way the
// read's own failure is the one reported, so this one is dropped, rather than left as an error nothing handles.
function ignoreCancelFailure(): void {
    // Nothing to do.
}

// Hands over the records read so far, a chunk at a time. Only full chunks go until the text has all been read, then the
// rest goes too. The abort is checked before each chunk, because a receiver can abort between asking for one chunk and
// the next.
function* takeChunks(records: ParsedRecord[], recordsPerChunk: number, abortSignal: AbortSignal, isFinal: boolean): Generator<ParsedRecordsChunk> {
    while (records.length >= recordsPerChunk || (isFinal && records.length > 0)) {
        abortSignal.throwIfAborted();
        yield { records: records.splice(0, recordsPerChunk), typeId: 'parsingRecordArray' };
    }
}

// A preview cut short can stop part way through its last record, so that record is left out. Otherwise a preview of the
// first 64 KB would count one record more than the same text read again, which ends at its last line ending. A record
// cut inside a quoted value runs to the end of the text, so it is the last record either way. supacsv reports no
// problems, so a preview never has issues.
function parseTextWithDelimiter(text: string, delimiter: ValueDelimiterId, isComplete: boolean): { issues: SampleIssue[]; records: ParsedRecord[] } {
    if (text === '') return { issues: [], records: [] };
    const rows = parseTextRows<string[]>(text, { ...PARSE_OPTIONS, delimiter: getValueDelimiterCharacter(delimiter) });
    const isCut = !isComplete && !text.endsWith('\n') && !text.endsWith('\r');
    if (isCut) rows.pop();
    return { issues: [], records: rows.map((values) => values.map((value) => (value === '' ? null : value))) };
}
