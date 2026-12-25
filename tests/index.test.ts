// ── External Dependencies & Registrations
import { describe, expect, it, vi } from 'vitest';

// ── Local Framework
import { Tool } from '@/index';
import { constructOtherValueDelimiterId, constructTextDecoder } from '@dpuse/dpuse-shared';
import type { ParsedRecordsChunk, ParseStreamOptions, ParseStreamSummary, ToolConfig, ValueDelimiterId } from '@dpuse/dpuse-shared';

// ── Mocks ────────────────────────────────────────────────────────────────────────────────────────────────────────────

// The shared decoder runs as it is, except for 'cp850'. The browser cannot read that encoding, so the shared decoder
// would load the decoder tool from the network. A stand-in decoder is returned instead, in which 0x82 is 'é'.
vi.mock('@dpuse/dpuse-shared', async (importOriginal) => {
    const original = await importOriginal<typeof import('@dpuse/dpuse-shared')>();
    const decode = (input?: Uint8Array): string => Array.from(input ?? [], (byte) => (byte === 0x82 ? 'é' : String.fromCodePoint(byte))).join('');
    const constructTextDecoder: typeof original.constructTextDecoder = (encodingId, toolConfigs) =>
        encodingId === 'cp850' ? Promise.resolve({ decode, encoding: 'cp850' }) : original.constructTextDecoder(encodingId, toolConfigs);
    return { ...original, constructTextDecoder: vi.fn(constructTextDecoder) };
});

// ── Constants ────────────────────────────────────────────────────────────────────────────────────────────────────────

const REPLACEMENT_CHARACTER = '\u{FFFD}';
const UNIT_SEPARATOR = '\u{1F}';

// Only read by 'loadTool', which these tests never reach.
const TOOL_CONFIGS: ToolConfig[] = [
    {
        description: {},
        firstCreatedAt: null,
        icon: null,
        iconDark: null,
        id: 'dpuse-tool-iconv-lite-decoder',
        label: {},
        lastUpdatedAt: null,
        status: null,
        statusId: null,
        typeId: 'tool',
        vendorAccountURL: null,
        vendorDocumentationURL: null,
        vendorHomeURL: null,
        version: '1.0.0'
    }
];

// ── Tests ────────────────────────────────────────────────────────────────────────────────────────────────────────────

// The preview's text as the bytes the parser is given, in UTF-8 unless a test says otherwise.
function parsePreview(text: string | Uint8Array, valueDelimiterIds: ValueDelimiterId[], isComplete = false, encodingId = 'utf-8'): ReturnType<Tool['parsePreview']> {
    const bytes = typeof text === 'string' ? new TextEncoder().encode(text) : text;
    return new Tool(TOOL_CONFIGS).parsePreview(bytes, { dataFormatId: 'dtv', encodingId, isComplete, valueDelimiterIds });
}

function streamOf(content: string | Uint8Array): ReadableStream<Uint8Array> {
    return new ReadableStream<Uint8Array>({
        start(controller): void {
            controller.enqueue(typeof content === 'string' ? new TextEncoder().encode(content) : content);
            controller.close();
        }
    });
}

function buildStreamOptions(overrides: Partial<ParseStreamOptions> = {}): ParseStreamOptions {
    return { abortSignal: new AbortController().signal, chunkSize: undefined, dataFormatId: 'dtv', encodingId: 'utf-8', valueDelimiterId: ',', ...overrides };
}

// Reads a parse through, keeping each chunk and the summary it ends with.
async function readParse(stream: ReadableStream<Uint8Array>, options: ParseStreamOptions): Promise<{ chunks: ParsedRecordsChunk[]; summary: ParseStreamSummary }> {
    const parsing = new Tool(TOOL_CONFIGS).parseStream(stream, options);
    const chunks: ParsedRecordsChunk[] = [];
    let result = await parsing.next();
    while (result.done !== true) {
        chunks.push(result.value);
        result = await parsing.next();
    }
    return { chunks, summary: result.value };
}

describe('Tool', () => {
    describe('parsePreview', () => {
        it('leaves out the record a preview cut short stops part way through, without an issue', async () => {
            const cutShort = await parsePreview('1,a\n2,b\n3,c', [','], false);
            const whole = await parsePreview('1,a\n2,b\n3,c', [','], true);

            expect(cutShort.parsedRecords).toEqual([
                ['1', 'a'],
                ['2', 'b']
            ]);
            expect(cutShort.issues).toEqual([]);
            expect(whole.parsedRecords).toEqual([
                ['1', 'a'],
                ['2', 'b'],
                ['3', 'c']
            ]);
        });

        it('keeps every record of a preview cut short at a line ending', async () => {
            const result = await parsePreview('1,a\n2,b\n', [','], false);

            expect(result.parsedRecords).toEqual([
                ['1', 'a'],
                ['2', 'b']
            ]);
        });

        it('decodes the preview with the encoding it was read in, as parseStream does', async () => {
            const result = await parsePreview(new Uint8Array([0x63, 0x61, 0x66, 0xe9, 0x2c, 0x31, 0x0a]), [','], true, 'windows-1252'); // 'café,1' in windows-1252.

            expect(result.parsedRecords).toEqual([['café', '1']]);
        });

        it('decodes a preview in an encoding the browser cannot read with the shared decoder, handing it the tool configs', async () => {
            const result = await parsePreview(new Uint8Array([0x63, 0x61, 0x66, 0x82, 0x2c, 0x31, 0x0a]), [','], true, 'cp850'); // 'café,1' in cp850.

            expect(constructTextDecoder).toHaveBeenLastCalledWith('cp850', TOOL_CONFIGS);
            expect(result.parsedRecords).toEqual([['café', '1']]);
        });

        it('detects the value delimiter that splits every record evenly', async () => {
            const result = await parsePreview('name;age\nAda;36\nGrace;85\n', [',', ';', '\t']);

            expect(result.valueDelimiterId).toBe(';');
            expect(result.parsedRecords).toEqual([
                ['name', 'age'],
                ['Ada', '36'],
                ['Grace', '85']
            ]);
        });

        // The unit separator's id is the text '0x1F', so the parser must be given the character itself.
        it('splits values on the unit separator character', async () => {
            const result = await parsePreview(`name${UNIT_SEPARATOR}age\nAda${UNIT_SEPARATOR}36\n`, ['0x1F']);

            expect(result.valueDelimiterId).toBe('0x1F');
            expect(result.parsedRecords).toEqual([
                ['name', 'age'],
                ['Ada', '36']
            ]);
        });

        it.each([
            ['prose with commas in some lines', 'The quick brown fox.\nIt jumped, then ran, then hid.\nThe end.\nNothing more to say, really.\n'],
            ['a single column of values', 'Ada\nGrace\nKatherine\n'],
            ['empty text', '']
        ])('reports %s as not delimited', async (_description, text) => {
            const result = await parsePreview(text, [',', ';', '\t']);

            expect(result.valueDelimiterId).toBeUndefined();
        });

        it('allows a few ragged rows in delimited text', async () => {
            const result = await parsePreview('name,age,city\nAda,36,London\nGrace,85\nKatherine,101,Hampton\n', [',', ';']);

            expect(result.valueDelimiterId).toBe(',');
        });

        it('keeps the records of text that is not delimited, so it can still be shown as a table', async () => {
            const result = await parsePreview('Ada\nGrace\n', [',']);

            expect(result.valueDelimiterId).toBeUndefined();
            expect(result.parsedRecords).toEqual([['Ada'], ['Grace']]);
        });

        it('reads a quote inside a value that is not quoted as part of the value', async () => {
            const result = await parsePreview('a,b\nab"c,1\n', [',', ';']);

            expect(result.issues).toEqual([]);
            expect(result.valueDelimiterId).toBe(',');
            expect(result.parsedRecords).toEqual([
                ['a', 'b'],
                ['ab"c', '1']
            ]);
        });

        it('reports no issues for text that parses cleanly', async () => {
            const result = await parsePreview('name;age\nAda;36\n', [',', ';']);

            expect(result.issues).toEqual([]);
        });

        it('rules out a delimiter whose parse fails', async () => {
            const result = await parsePreview('"x,y";1\n"z,w";2\n', [',', ';']);

            expect(result.valueDelimiterId).toBe(';');
            expect(result.parsedRecords).toEqual([
                ['x,y', '1'],
                ['z,w', '2']
            ]);
        });

        it('keeps the records before a quoted value cut off at the end of the preview', async () => {
            const result = await parsePreview('a,b\n1,2\n3,"multi\nline', [',']);

            expect(result.issues).toEqual([]);
            expect(result.valueDelimiterId).toBe(',');
            expect(result.parsedRecords).toEqual([
                ['a', 'b'],
                ['1', '2']
            ]);
        });

        // Papa Parse does not say whether a value was quoted, so an empty quoted value cannot be kept apart.
        it('reports no issues, and reads a quote never closed as one value to the end of the text', async () => {
            const result = await parsePreview('a,b\n1,2\n3,"never closed\n4,5\n', [','], true);

            expect(result.issues).toEqual([]);
            expect(result.parsedRecords).toEqual([
                ['a', 'b'],
                ['1', '2'],
                ['3', 'never closed\n4,5\n']
            ]);
        });

        it('joins the characters after a closing quote to the value', async () => {
            const result = await parsePreview('a,b\n1,"x"y\n2,3\n', [','], true);

            expect(result.issues).toEqual([]);
            expect(result.parsedRecords).toEqual([
                ['a', 'b'],
                ['1', 'xy'],
                ['2', '3']
            ]);
        });

        it('reads an empty value as null, quoted or not, and keeps spaces as written', async () => {
            const result = await parsePreview('"",, ,"a"\n', [',']);

            expect(result.parsedRecords[0]).toEqual([null, null, ' ', 'a']);
        });

        it.each([
            ['\r\n', 'a\r\nb\r\nc'],
            ['\n', 'a\nb\nc'],
            ['\r', 'a\rb\rc']
        ])('detects %j as the record delimiter', async (recordDelimiterId, text) => {
            const result = await parsePreview(text, [',']);
            expect(result.recordDelimiterId).toBe(recordDelimiterId);
        });
    });

    describe('parseStream', () => {
        it('reads with a value delimiter the user typed, however many characters it has', async () => {
            const { chunks } = await readParse(streamOf('a||b\n1||2|3\n'), buildStreamOptions({ valueDelimiterId: constructOtherValueDelimiterId('||') }));

            expect(chunks.flatMap((chunk) => chunk.records)).toEqual([
                ['a', 'b'],
                ['1', '2|3']
            ]);
        });

        it('skips blank lines, which the other parser tools read as records', async () => {
            const { chunks, summary } = await readParse(streamOf('a,b\n\n1,2\n'), buildStreamOptions());

            expect(chunks.flatMap((chunk) => chunk.records)).toEqual([
                ['a', 'b'],
                ['1', '2']
            ]);
            expect(summary).toMatchObject({ emptyLineCount: 1, lineCount: 4, recordCount: 2 });
        });

        // supacsv decodes UTF-8 itself, so the characters it could not read are not counted.
        it('counts the characters decoding put in place of bytes that are not text, except in UTF-8', async () => {
            const bytes = new Uint8Array([0x63, 0x61, 0x66, 0xe9, 0x2c, 0x0a]); // 'café,' in Windows-1252.

            const { chunks, summary } = await readParse(streamOf(bytes), buildStreamOptions());
            const { summary: textSummary } = await readParse(streamOf(new Uint8Array([0x61, 0x00, 0x0a, 0x00, 0x62])), buildStreamOptions({ encodingId: 'utf-16le' }));

            expect(chunks[0]?.records).toEqual([[`caf${REPLACEMENT_CHARACTER}`, null]]);
            expect(summary.replacementCharacterCount).toBeUndefined();
            expect(textSummary.replacementCharacterCount).toBe(1); // The last byte is half a character.
        });

        it('streams records in chunks of the requested size, then summarises them', async () => {
            const { chunks, summary } = await readParse(streamOf('a,b\n1,2\n3,4\n5,6\n'), buildStreamOptions({ chunkSize: 2 }));

            expect(chunks.map((chunk) => chunk.typeId)).toEqual(['parsingRecordArray', 'parsingRecordArray']);
            expect(chunks.map((chunk) => chunk.records)).toEqual([
                [
                    ['a', 'b'],
                    ['1', '2']
                ],
                [
                    ['3', '4'],
                    ['5', '6']
                ]
            ]);
            expect(summary).toEqual({
                byteCount: 16,
                commentLineCount: 0,
                emptyLineCount: 1,
                issueCount: 0,
                issues: [],
                lineCount: 5,
                nonUniformRecordCount: 0,
                recordCount: 4,
                replacementCharacterCount: undefined // supacsv decodes UTF-8 itself.
            });
        });

        it('waits for the parser to take more text when one chunk overfills it, then reads every record', async () => {
            const recordCount = 50_000; // About 0.5 MB in one chunk, far past the parser's 16 KB buffer, so writing it returns false.

            const { chunks, summary } = await readParse(streamOf('1,2\n'.repeat(recordCount)), buildStreamOptions());

            expect(chunks.reduce((total, chunk) => total + chunk.records.length, 0)).toBe(recordCount);
            expect(summary.recordCount).toBe(recordCount);
        });

        it('reads a piece larger than a slice, with a character split between slices', async () => {
            const value = 'é'.repeat(300_000); // 600,000 bytes, so a slice of 1,048,576 bytes ends inside the second record's 'é'.

            const { chunks } = await readParse(streamOf(`${value}\n${value}\n${value}\n`), buildStreamOptions());

            expect(chunks.flatMap((chunk) => chunk.records)).toEqual([[value], [value], [value]]);
        });

        // Line endings are counted four bytes at a time from where the piece starts in its buffer, so every start and
        // every place a piece can be cut is tried.
        it('counts every line ending, wherever a piece starts in its buffer and wherever the text is cut', async () => {
            const text = 'a\tb,é\r\nc,d\n\ne,"f\rg"\r\r\nh,i\n';
            const bytes = new TextEncoder().encode(text);
            const lineCount = text.split(/\r\n|\r|\n/u).length;
            const lineCounts: number[] = [];

            for (let bufferStart = 0; bufferStart < 8; bufferStart++) {
                for (let cut = 0; cut <= bytes.length; cut++) {
                    const buffer = new Uint8Array(bufferStart + bytes.length);
                    buffer.set(bytes, bufferStart);
                    const pieces = [buffer.subarray(bufferStart, bufferStart + cut), buffer.subarray(bufferStart + cut)];
                    const stream = new ReadableStream<Uint8Array>({
                        start(controller): void {
                            for (const piece of pieces) controller.enqueue(piece);
                            controller.close();
                        }
                    });
                    const { summary } = await readParse(stream, buildStreamOptions());
                    lineCounts.push(summary.lineCount);
                }
            }

            expect(lineCount).toBe(8);
            expect(new Set(lineCounts)).toEqual(new Set([lineCount]));
        });

        // Each piece ends part way through a record, so the record held back from one piece must be read with the next.
        it('reads records cut between pieces as it reads them in one piece', async () => {
            const text = 'a,b\r\n1,"multi\r\nline"\r\n22,"x,y"\r\n333,4\r\n';
            const pieces = ['a,b\r', '\n1,"mul', 'ti\r\nline"\r\n2', '2,"x', ',y"\r\n33', '3,4\r\n'];
            const stream = new ReadableStream<Uint8Array>({
                start(controller): void {
                    for (const piece of pieces) controller.enqueue(new TextEncoder().encode(piece));
                    controller.close();
                }
            });

            const { chunks, summary } = await readParse(stream, buildStreamOptions());
            const { chunks: wholeChunks, summary: wholeSummary } = await readParse(streamOf(text), buildStreamOptions());

            expect(pieces.join('')).toBe(text);
            expect(chunks.flatMap((chunk) => chunk.records)).toEqual([
                ['a', 'b'],
                ['1', 'multi\r\nline'],
                ['22', 'x,y'],
                ['333', '4']
            ]);
            expect(chunks.flatMap((chunk) => chunk.records)).toEqual(wholeChunks.flatMap((chunk) => chunk.records));
            expect(summary).toEqual(wholeSummary);
            expect(summary).toMatchObject({ emptyLineCount: 1, lineCount: 6, recordCount: 4 });
        });

        it('splits values with the delimiter it is given', async () => {
            const { chunks } = await readParse(streamOf('a;b\n1;2\n'), buildStreamOptions({ valueDelimiterId: ';' }));

            expect(chunks.map((chunk) => chunk.records)).toEqual([
                [
                    ['a', 'b'],
                    ['1', '2']
                ]
            ]);
        });

        // Papa Parse does not say whether a value was quoted, so an empty quoted value cannot be kept apart.
        it('reads an empty value as null, quoted or not, and keeps spaces as written', async () => {
            const { chunks } = await readParse(streamOf('"",, ,"a"\n'), buildStreamOptions());

            expect(chunks[0]?.records[0]).toEqual([null, null, ' ', 'a']);
        });

        // 'macroman' is jschardet's 'MacRoman' in lower case; browsers only decode it as 'macintosh', where 0x8e is
        // 'é'.
        it('decodes with the browser name for the encoding id', async () => {
            const macRomanBytes = new Uint8Array([0x63, 0x61, 0x66, 0x8e, 0x2c, 0x31, 0x0a]); // 'café,1' and a line break.

            const { chunks } = await readParse(streamOf(macRomanBytes), buildStreamOptions({ chunkSize: 10, encodingId: 'macroman' }));

            expect(chunks.map((chunk) => chunk.records)).toEqual([[['café', '1']]]);
        });

        it('decodes an encoding the browser cannot read with the shared decoder, handing it the tool configs', async () => {
            const cp850Bytes = new Uint8Array([0x63, 0x61, 0x66, 0x82, 0x2c, 0x31, 0x0a]); // 'café,1' and a line break.

            const { chunks } = await readParse(streamOf(cp850Bytes), buildStreamOptions({ chunkSize: 10, encodingId: 'cp850' }));

            expect(constructTextDecoder).toHaveBeenLastCalledWith('cp850', TOOL_CONFIGS);
            expect(chunks.map((chunk) => chunk.records)).toEqual([[['café', '1']]]);
        });

        it('counts records with a different number of values rather than failing, so an audit can report them', async () => {
            const { summary } = await readParse(streamOf('a,b\n1,2,3\n4,5\n'), buildStreamOptions());

            expect(summary).toMatchObject({ nonUniformRecordCount: 1, recordCount: 3 });
        });

        it('reads no further until the next chunk is asked for', async () => {
            const encoder = new TextEncoder();
            const pull = vi.fn((controller: ReadableStreamDefaultController<Uint8Array>) => {
                controller.enqueue(encoder.encode('1\n2\n'));
            });
            const parsing = new Tool(TOOL_CONFIGS).parseStream(new ReadableStream<Uint8Array>({ pull }, { highWaterMark: 0 }), buildStreamOptions({ chunkSize: 2 }));

            await parsing.next();
            const pullCount = pull.mock.calls.length;
            await new Promise((resolve) => setTimeout(resolve, 20));

            expect(pull).toHaveBeenCalledTimes(pullCount);
            await parsing.return({} as ParseStreamSummary);
        });

        it('cancels the stream when the receiver stops before the end', async () => {
            const cancel = vi.fn();
            const stream = new ReadableStream<Uint8Array>({
                start(controller): void {
                    controller.enqueue(new TextEncoder().encode('a\nb\nc\n')); // Then never ends.
                },
                cancel
            });

            const parsing = new Tool(TOOL_CONFIGS).parseStream(stream, buildStreamOptions({ chunkSize: 1 }));
            for await (const chunk of parsing) {
                expect(chunk.records).toEqual([['a']]);
                break; // Stops after the first chunk, as a store does when its write fails.
            }

            expect(cancel).toHaveBeenCalled();
        });

        it('hands over a new array for each chunk, so a receiver can keep one', async () => {
            const { chunks } = await readParse(streamOf('a\nb\nc\nd\ne\n'), buildStreamOptions({ chunkSize: 1 }));

            expect(chunks.map((chunk) => chunk.records)).toEqual([[['a']], [['b']], [['c']], [['d']], [['e']]]);
        });

        it('rejects with the stream’s failure, and leaves no error unhandled when it then cancels the stream', async () => {
            const stream = new ReadableStream<Uint8Array>({
                pull(controller): void {
                    controller.enqueue(new TextEncoder().encode('a\nb\n'));
                    controller.error(new Error('The download stopped.'));
                }
            });

            await expect(readParse(stream, buildStreamOptions({ chunkSize: 1 }))).rejects.toThrow('The download stopped.');
        });

        it('leaves no error unhandled when the read is stopped and the stream fails to cancel', async () => {
            const stream = new ReadableStream<Uint8Array>({
                start(controller): void {
                    controller.enqueue(new TextEncoder().encode('a\nb\n')); // Then never ends.
                },
                cancel(): void {
                    throw new Error('Cancel failed.');
                }
            });
            const abortController = new AbortController();
            const parsing = new Tool(TOOL_CONFIGS).parseStream(stream, buildStreamOptions({ abortSignal: abortController.signal, chunkSize: 1 }));

            await parsing.next();
            abortController.abort(new Error('Stopped.'));

            await expect(parsing.next()).rejects.toThrow('Stopped.');
        });

        it('reads an empty stream as no records', async () => {
            const { chunks, summary } = await readParse(streamOf(''), buildStreamOptions());

            expect(chunks).toEqual([]);
            expect(summary.recordCount).toBe(0);
        });

        it('rejects with the signal’s reason when the operation is aborted before it starts reading', async () => {
            const abortController = new AbortController();
            abortController.abort(new Error('Stopped.'));

            await expect(readParse(streamOf('a,b\n'), buildStreamOptions({ abortSignal: abortController.signal }))).rejects.toThrow('Stopped.');
        });

        it('rejects with the signal’s reason and cancels the stream when aborted while reading, even if the stream is not tied to the signal', async () => {
            const cancel = vi.fn();
            const stream = new ReadableStream<Uint8Array>({
                start(controller): void {
                    controller.enqueue(new TextEncoder().encode('a,b\n1,2\n')); // Then never ends.
                },
                cancel
            });
            const abortController = new AbortController();
            const parsing = new Tool(TOOL_CONFIGS).parseStream(stream, buildStreamOptions({ abortSignal: abortController.signal, chunkSize: 1 }));

            await parsing.next();
            abortController.abort(new Error('Stopped.'));

            await expect(parsing.next()).rejects.toThrow('Stopped.');
            expect(cancel).toHaveBeenCalled();
        });
    });
});
