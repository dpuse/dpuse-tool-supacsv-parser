// ── External Dependencies & Registrations
import { parse as parseStreamRows } from 'supacsv/stream';
import { parse as parseTextRows } from 'supacsv/sync';

// ── DPUse Framework
import { constructIssueCollector, constructTextDecoder, countReplacementCharacters } from '@dpuse/dpuse-shared';
import { getValueDelimiterCharacter, ignoreErrors, parseDelimitedPreview } from '@dpuse/dpuse-shared';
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

// ── Constants ────────────────────────────────────────────────────────────────────────────────────────────────────────

// WebKit hands over a file stream in pieces of about 18 MB, against about 2 MB in Chromium. Each piece is handed to
// supacsv in slices of this size, as the other parser tools parse it, so the tools are compared on the same work.
const MAX_SLICE_BYTE_COUNT = 1_048_576;

const DEFAULT_RECORD_BUFFER_SIZE = 10_000;

const LINE_FEED = 10;
const CARRIAGE_RETURN = 13;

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
     * Any other encoding is decoded to text first, with the decoder the other parser tools use. supacsv asks for the
     * next piece only once the records before it have been handed over, so a slow receiver holds the read back.
     */
    async *parseStream(stream: ReadableStream<Uint8Array>, options: ParseStreamOptions): AsyncGenerator<ParsedRecordsChunk, ParseStreamSummary, undefined> {
        options.abortSignal.throwIfAborted();
        const recordsPerChunk = Math.max(1, Math.floor(options.chunkSize ?? DEFAULT_RECORD_BUFFER_SIZE));
        const { summariseIssues } = constructIssueCollector();
        const reader = stream.getReader();
        // The stream may not be tied to the signal, so an abort cancels the read rather than waiting for the next
        // piece.
        const cancelRead = (): void => {
            ignoreErrors(() => void reader.cancel(options.abortSignal.reason));
        };
        options.abortSignal.addEventListener('abort', cancelRead, { once: true });

        try {
            const decoder = await constructTextDecoder(options.encodingId, this.toolConfigs);
            const pieceCounts: PieceCounts = { byteCount: 0, lastCharacterCode: undefined, lineEndingCount: 0, replacementCharacterCount: undefined };
            const pieces = decoder.encoding === 'utf-8' ? readBytes(reader, pieceCounts, options.abortSignal) : readText(reader, decoder, pieceCounts, options.abortSignal);
            const { lineEnding, readPieces } = await determineLineEnding(pieces);
            const records: ParsedRecord[] = [];
            let firstValueCount: number | undefined;
            let nonUniformRecordCount = 0;
            let recordCount = 0;
            const rows = parseStreamRows<string[]>(readPieces, { ...PARSE_OPTIONS, delimiter: getValueDelimiterCharacter(options.valueDelimiterId), newline: lineEnding });
            for await (const values of rows) {
                if (firstValueCount === undefined) firstValueCount = values.length;
                else if (values.length !== firstValueCount) nonUniformRecordCount++;
                records.push(values.map((value) => (value === '' ? null : value)));
                recordCount++;
                if (records.length >= recordsPerChunk) yield* takeChunks(records, recordsPerChunk, options.abortSignal, false);
            }
            options.abortSignal.throwIfAborted();
            yield* takeChunks(records, recordsPerChunk, options.abortSignal, true);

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
            options.abortSignal.removeEventListener('abort', cancelRead);
            ignoreErrors(() => void reader.cancel()); // Releases the item when the receiver stops before the end. A stream already read through ignores it.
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

function codeAt(piece: Piece, index: number): number | undefined {
    return typeof piece === 'string' ? piece.codePointAt(index) : piece[index];
}

function indexOfCode(piece: Piece, code: number): number {
    return typeof piece === 'string' ? piece.indexOf(String.fromCodePoint(code)) : piece.indexOf(code);
}

// A carriage return at the end of the slice before is counted there, so a line feed that starts this slice after it is
// not counted again.
function countLineEndingBytes(bytes: Uint8Array, previousCharacterCode: number | undefined): number {
    let count = 0;
    for (let index = bytes.indexOf(LINE_FEED); index !== -1; index = bytes.indexOf(LINE_FEED, index + 1)) {
        const characterBefore = index === 0 ? previousCharacterCode : bytes[index - 1];
        if (characterBefore !== CARRIAGE_RETURN) count++;
    }
    for (let index = bytes.indexOf(CARRIAGE_RETURN); index !== -1; index = bytes.indexOf(CARRIAGE_RETURN, index + 1)) count++;
    return count;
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
